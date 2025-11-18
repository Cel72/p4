import grpc
from concurrent import futures

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.fs as fs
from sqlalchemy import create_engine, text
import time
import requests

import lender_pb2
import lender_pb2_grpc


class Lender(lender_pb2_grpc.LenderServicer):
    def DbToHdfs(self, request, context):
        # TODO:
        # 1) Connect to MySQL (retry if needed)
        # 2) Perform the JOIN + filter with loan amount limits
        # 3) Upload the table to /hdma-wi-2021.parquet in HDFS
        #    replication=2 and 1 MB block size.
        # 4) Return a StatusString
        
        try:
            # Create a MySQL Engine with retry function
            # in case MySQL hasn't fully started yet.
            engine = None
            for attempt in range(10):
                try:
                    engine = create_engine("mysql+mysqlconnector://root:abc@mysql:3306/CS544")
                    conn = engine.connect()
                    break
                except Exception as e:
                    print(f"MySQL not ready yet? Retrying... (attempt {attempt+1}/10)")
                    time.sleep(5)
            if engine is None:
                return lender_pb2.StatusString(status="Error: Could not connect to MySQL after 10 attempts")

            df = pd.read_sql(
                """
                SELECT L.*, T.loan_type_name
                FROM loans L
                INNER JOIN loan_types T ON L.loan_type_id = T.id
                WHERE L.loan_amount > 30000
                  AND L.loan_amount < 800000
                """,
                conn
            )

            row_count = len(df)  # How many rows are in the filtered DataFrame
            table = pa.Table.from_pandas(df)

            # Create HDFS object
            hdfs = fs.HadoopFileSystem(
                host="boss",
                port=9000,
                user="root",
                replication=2,
                default_block_size=1 * 1024 * 1024
            )

            # Write table to parquet file
            pq.write_table(table, "/hdma-wi-2021.parquet", filesystem=hdfs, compression="snappy")

            # StatusString with how many rows were uploaded
            return lender_pb2.StatusString(
                status=f"DbToHdfs done. {row_count} rows."
            )

        except Exception as e:
            return lender_pb2.StatusString(status=f"Error in DbToHdfs: {str(e)}")


    def BlockLocations(self, request, context):
        # TODO
        # For a given file_path, return python dict (map in proto)
        # how many blocks are stored by each DataNode
        # key = DataNode location
        #   use GETFILEBLOCKLOCATIONS operation
        # value = number of blocks on that node
        # WebHDFS runs on port 9870

        file_path = request.path
        url = f"http://boss:9870/webhdfs/v1{file_path}?op=GETFILEBLOCKLOCATIONS"

        try:
            r = requests.get(url)

            # If the file DNE in HDFS, NameNode returns 404 and an empty dict.
            if r.status_code == 404:
                return lender_pb2.BlockLocationsResp(block_entries={})
            r.raise_for_status()        
            data = r.json()

            if "BlockLocations" not in data:
                return lender_pb2.BlockLocationsResp(block_entries={})

            # Extract the "BlockLocation" list
            block_list = data["BlockLocations"].get("BlockLocation", [])
            block_map = {}

            # Iterate over each block in the block_list
            for block in block_list:
                host_list = block.get("hosts", [])
                for host in host_list:
                    block_map[host] = block_map.get(host, 0) + 1

            return lender_pb2.BlockLocationsResp(block_entries=block_map)

        except Exception as e:
            return lender_pb2.BlockLocationsResp(block_entries={})


    def CalcAvgLoan(self, request, context):
        # TODO
        # Read hdma-wi-2021.parquet
        # filter to rows with specified county code
        # return the average loan amout from the filtered table (int)
        #   source="create" if data from big parquet file
        #   source="reuse" if data from count-specific file
        # write filtered data to file named partitions/<county_code>.parquet
        #   should have 1x replication
        # TODO: make CalcAvgLoan tolerant to a single DataNode failure

        try:
            county_code = request.county_code
            # The big file in HDFS with 2× replication
            big_parquet = "/hdma-wi-2021.parquet"
            # The county-specific partition file with 1× replication
            partition_parquet = f"/partitions/{county_code}.parquet"

            # Hadoop FS object for reading/writing 1× replication partition files
            single_rep_fs = fs.HadoopFileSystem(
                host="boss",
                port=9000,
                user="root",
                replication=1,
                default_block_size=1 * 1024 * 1024 # 1MB
            )

            # A second FS object for reading the big file (2× replication).
            big_fs = fs.HadoopFileSystem(
                host="boss",
                port=9000,
                user="root"
            )

            # Attempt to read the partition file first
            try:
                src = "reuse"
                table = pq.read_table(partition_parquet, filesystem=single_rep_fs)

            except FileNotFoundError:
                # If the partition file is missing in HDFS
                src = "create"
                # Filter from the big file 
                table = pq.read_table(
                    big_parquet,
                    filesystem=big_fs,
                    filters=[("county_code", "=", county_code)]
                )
                # Write the partition with 1× replication
                pq.write_table(table, partition_parquet, filesystem=single_rep_fs)

            except OSError:
                # The file "exists" in metadata, but is physically missing/corrupted
                # due to a single DataNode failure. => 'recreate'
                src = "recreate"
                table = pq.read_table(
                    big_parquet,
                    filesystem=big_fs,
                    filters=[("county_code", "=", county_code)]
                )
                pq.write_table(table, partition_parquet, filesystem=single_rep_fs)

            # Convert the table to a DataFrame for the average calculation
            df = table.to_pandas()
            if len(df) == 0:
                # No rows for this county_code
                avg_loan = 0
            else:
                avg_loan = int(df["loan_amount"].mean())

            return lender_pb2.CalcAvgLoanResp(
                avg_loan=avg_loan,
                source=src,
                error=""
            )

        except Exception as e:
            return lender_pb2.CalcAvgLoanResp(error=str(e))

# Start gRPC server
print("Starting gRPC server on port 5000...")
server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
lender_pb2_grpc.add_LenderServicer_to_server(Lender(), server)
server.add_insecure_port("0.0.0.0:5000")
server.start()
server.wait_for_termination()

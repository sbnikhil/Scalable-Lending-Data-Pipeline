import grpc
from concurrent import futures
import mysql.connector
import pandas as pd
import pyarrow.parquet as pq
import pyarrow as pa
import pyarrow.fs
from pyarrow.fs import HadoopFileSystem
import lender_pb2
import lender_pb2_grpc
import time
import requests

class LenderService(lender_pb2_grpc.LenderServicer):

    def DbToHdfs(self, request, context):
        try:
            connection= mysql.connector.connect(
                host="mysql",
                user="root",
                password="abc",
                database="CS544"
            )
            connection = mysql.connector.connect(host="mysql", user="root", password="abc", database="CS544")
            df = pd.read_sql("""
                SELECT loans.*, loan_types.loan_type_name
                FROM loans
                INNER JOIN loan_types ON loans.loan_type_id = loan_types.id
                WHERE loan_amount BETWEEN 30000 AND 800000
            """, connection)
            connection.close()
            
            table = pa.Table.from_pandas(df)
            hadoop_filesystem = HadoopFileSystem("boss", 9000, default_block_size=1024*1024, replication=2)
            pq.write_table(table, "/hdma-wi-2021.parquet", filesystem=hadoop_filesystem, compression="snappy")
            
            return lender_pb2.StatusString(status="Success")
        
        except Exception as e:
            return lender_pb2.StatusString(status=str(e))

    def BlockLocations(self, request, context):
        try:
            url = f"http://boss:9870/webhdfs/v1{request.path}?op=GETFILEBLOCKLOCATIONS"
            resp = requests.get(url)
            resp.raise_for_status()
            response_data = resp.json()
            locations = {}
            for b in response_data["BlockLocations"]["BlockLocation"]:
                for node in b["hosts"]:
                    if node in locations:
                        locations[node] += 1  
                    else:
                        locations[node] = 1

            return lender_pb2.BlockLocationsResp(block_entries=locations, error="")
        except Exception as e:
            return lender_pb2.BlockLocationsResp(block_entries={}, error=str(e))

    def CalcAvgLoan(self, request, context):
        try:
            hadoop_filesystem = HadoopFileSystem("boss", 9000, replication=1)
            partition_path = f"/partitions/{request.county_code}.parquet"

            file_info = hadoop_filesystem.get_file_info(partition_path)
            
            if file_info.type == pa.fs.FileType.File and file_info.size > 0:
                try:
                    table = pq.read_table(partition_path, filesystem=hadoop_filesystem)
                    source = "reuse"
                except OSError:
                    table = pq.read_table("/hdma-wi-2021.parquet", filesystem=hadoop_filesystem, filters=[("county_code", "=", request.county_code)])
                    pq.write_table(table, partition_path, filesystem=hadoop_filesystem)
                    source = "recreate"
            else:
                table = pq.read_table("/hdma-wi-2021.parquet", filesystem=hadoop_filesystem, filters=[("county_code", "=", request.county_code)])
                pq.write_table(table, partition_path, filesystem=hadoop_filesystem)
                source = "create"

            avg_loan = int(table.column("loan_amount").to_numpy().mean()) if table.num_rows > 0 else 0
            return lender_pb2.CalcAvgLoanResp(avg_loan=avg_loan, source=source, error="")

        except Exception as e:
            return lender_pb2.CalcAvgLoanResp(avg_loan=0, source="", error=str(e))

server = grpc.server(futures.ThreadPoolExecutor(max_workers=5))
lender_pb2_grpc.add_LenderServicer_to_server(LenderService(), server)
server.add_insecure_port("[::]:5000")
server.start()
server.wait_for_termination()

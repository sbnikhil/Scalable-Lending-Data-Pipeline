# Scalable Lending Data Pipeline
This project implements a distributed data pipeline that orchestrates data movement between a relational database (MySQL) and a distributed file system (HDFS). The system features a gRPC server that performs ETL (Extract, Transform, Load) operations, manages metadata via the WebHDFS API, and provides optimized analytical queries with built-in fault tolerance.

## System Architecture
The infrastructure is composed of a 6-container Docker cluster:
* **SQL Server:** Stores raw loan and loan-type data.
* **HDFS Cluster:** Consists of one NameNode and three DataNodes for distributed storage.
* **gRPC Server**: The central engine managing ETL logic and client requests.
* **Client**: A testing utility executed via `docker exec` to trigger pipeline operations.

## Core Engineering Features

### 1. Automated ETL
Automates the transition of data from relational to distributed storage:
* **Relational Join:** Performs an inner join between `loans` and `loan_types` to flatten the data structure.
* **Data Transformation:** Filters records based on specific loan amount thresholds ($30,000 < \text{amount} < 800,000$).
* **Distributed Persistence:** Uses **PyArrow** to write results to HDFS as Parquet files with $2\times$ replication and $1\text{MB}$ block sizes.

### 2. Metadata Mapping 
Communicates with the **WebHDFS REST API** (Port 9870) to expose the physical layer of the distributed system:
* Identifies physical DataNode container IDs associated with specific file blocks using `GETFILEBLOCKLOCATIONS`.
* Provides transparency into data distribution and storage locality across the cluster.

### 3. Fault Tolerance
Implements an optimized query engine with a multi-tier recovery strategy:
* **Tier 1 (Reuse):** Attempts to utilize pre-existing $1\times$ replicated Parquet partitions for rapid results.
* **Tier 2 (Create):** Generates new county-specific partitions if they do not exist.
* **Tier 3 (Fault Recovery):** Automatically detects DataNode failures (catching `OSError`) and regenerates lost $1\times$ partitions from the $2\times$ replicated master file, ensuring zero downtime.

## Technical Stack
* **Languages:** Python
* **Communication:** gRPC (Protobuf), WebHDFS (REST)
* **Storage:** HDFS (Apache Hadoop), MySQL
* **Processing:** PyArrow, Pandas, Apache Parquet
* **Orchestration:** Docker, Docker Compose

## Deployment & Usage

### 1. Build and Launch
```bash
# Set project environment variable
export PROJECT=p4

# Build the custom gRPC server
docker build . -f Dockerfile.server -t p4-server

# Deploy the cluster
docker compose up -d

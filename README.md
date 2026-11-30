# Data Shield Lakehouse

## Executive Summary

Data Shield Lakehouse is a local demonstration of an end-to-end data platform for synthetic payment transactions. It combines Kafka, Spark Structured Streaming, Delta Lake, MinIO, a batch analytics pipeline, an anomaly-scoring exercise, and a Streamlit dashboard.

The project demonstrates data engineering patterns and their integration. It is not a production fraud detection system and must not be used to make financial or customer decisions.

## Business Context

Payment platforms need to ingest transaction events, retain a traceable history, transform raw records into trusted analytical datasets, and make operational indicators available to analysts. This project demonstrates those steps with generated data and a small local container stack.

## Architecture Overview

```mermaid
flowchart TD
    producer[Synthetic transaction producer] --> kafka[Apache Kafka]
    kafka --> streaming[Spark Structured Streaming]
    streaming --> bronze[Bronze Delta table]
    bronze --> silver[Silver batch job]
    silver --> aggregation[Gold aggregation]
    silver --> anomaly[K-Means anomaly exercise]
    aggregation --> sales[Store sales dataset]
    anomaly --> results[Anomaly results]
    sales --> dashboard[Streamlit dashboard]
    results --> dashboard
```

### Processing Flow

| Stage | Processing mode | Current behavior | Output |
| --- | --- | --- | --- |
| Event generation | Continuous | Faker generates a synthetic transaction approximately every 0.5 seconds. | Kafka topic **transactions** |
| Bronze ingestion | Continuous | Spark reads Kafka JSON, applies a fixed schema, and appends records to Delta. | **s3a://bronze/transactions** |
| Silver refinement | On demand | Selects analytical fields, casts amount and timestamp, and removes duplicate transaction IDs. The CPF field is excluded. | **s3a://silver/transactions** |
| Gold aggregation | On demand | Groups Silver records by merchant and calculates total amount and transaction count. | **s3a://gold/vendas_por_loja** |
| Anomaly exercise | On demand | Fits K-Means with two clusters using transaction amount as the only feature. The cluster with the higher centroid is labeled **SUSPEITA**. | **s3a://gold/ml_fraud_detection** |
| Dashboard | Local application | Reads the two Gold datasets and presents store metrics, a revenue chart, and the anomaly label distribution. | Browser UI |

Bronze ingestion runs continuously after it is submitted. Silver, Gold, and model processing are separate batch jobs; the project does not schedule or automatically chain them.

## Data Products

| Dataset | Location | Main fields |
| --- | --- | --- |
| Bronze transactions | **s3a://bronze/transactions** | transaction_id, client_name, cpf, amount, store_name, category, payment_method, transaction_date, city, state |
| Silver transactions | **s3a://silver/transactions** | transaction_id, client_name, amount, store_name, category, payment_method, transaction_date, city, state |
| Store sales | **s3a://gold/vendas_por_loja** | store_name, total_vendas, qtd_transacoes |
| Anomaly results | **s3a://gold/ml_fraud_detection** | transaction_id, client_name, amount, store_name, is_anomaly |

The anomaly output uses the labels **SUSPEITA** and **NORMAL**, as defined by the current implementation.

## Technology Stack

| Area | Technology |
| --- | --- |
| Event generation | Python and Faker |
| Messaging | Apache Kafka and ZooKeeper |
| Stream and batch processing | Apache Spark 3.5.0 and PySpark |
| Table format | Delta Lake 3.0.0 |
| Object storage | MinIO with the S3 API |
| Dashboard | Streamlit, Pandas, and Plotly |
| Local infrastructure | Docker Compose |

The Compose file also starts Redis and Confluent Control Center. Redis is not currently used by the application code. Control Center provides a Kafka administration interface.

## Repository Structure

    .
    |-- dashboard.py
    |-- docker-compose.yaml
    |-- infra/
    |   |-- docker/
    |   +-- Dockerfile.spark
    |-- scripts/
    |   |-- producer.py
    |   |-- process_silver.py
    |   |-- process_gold.py
    |   +-- train_model.py
    +-- services/
        +-- streaming-engine/
            |-- ingest_bronze.py
            |-- producer.py
            |-- process_silver.py
            |-- process_gold.py
            +-- train_model.py

Docker Compose mounts **services/streaming-engine** into the Spark containers at **/app**. The **scripts** directory contains copies of the producer and batch jobs; the Compose setup uses the files under **services/streaming-engine**.

## Local Setup

### Prerequisites

- Git
- Docker Engine or Docker Desktop with the Docker Compose plugin
- Python 3.8 or later on the host for the dashboard
- Internet access while building the Spark image and installing Python packages

### Start the Infrastructure

Clone the repository and start the services from its root directory:

    git clone https://github.com/ricardoribs/data-shield-lakehouse.git
    cd data-shield-lakehouse
    docker compose up -d --build

Check service status:

    docker compose ps

The local service endpoints are:

| Service | Address |
| --- | --- |
| Kafka host listener | localhost:9092 |
| ZooKeeper | localhost:2181 |
| MinIO API | http://localhost:9000 |
| MinIO Console | http://localhost:9001 |
| Spark Master UI | http://localhost:8080 |
| Confluent Control Center | http://localhost:9021 |
| Redis | localhost:6379 |

### Create MinIO Buckets

Before running Spark jobs, open the MinIO Console at **http://localhost:9001** and create these buckets:

- **bronze**
- **silver**
- **gold**

The jobs write to these bucket names through the S3-compatible API. The Compose file and application scripts currently contain local demo credentials. Keep them restricted to a local environment and replace them with managed secrets before any shared or deployed use.

### Run the Pipeline

Use separate terminals for the continuous ingestion job and the event producer.

Submit Bronze ingestion:

    docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/ingest_bronze.py

The producer imports **Faker** and **kafka-python**. Install them in the running Spark container if they are not already available:

    docker compose exec spark-master python3 -m pip install Faker kafka-python

Start the producer:

    docker compose exec spark-master python3 /app/producer.py

The producer runs until interrupted. After Bronze has accumulated data, run the batch jobs as needed:

    docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/process_silver.py
    docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/process_gold.py
    docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /app/train_model.py

Run Silver before Gold and the anomaly job. The batch jobs overwrite their target Delta tables on each successful run.

### Run the Dashboard

The dashboard runs on the host and reads the Gold data from MinIO. Create a virtual environment and install its dependencies:

    python -m venv .venv

On Windows PowerShell:

    .venv\Scripts\Activate.ps1

On macOS or Linux:

    source .venv/bin/activate

Install the dashboard packages and start Streamlit:

    python -m pip install streamlit pandas plotly pyarrow s3fs
    streamlit run dashboard.py

Open the local URL printed by Streamlit, typically **http://localhost:8501**. Dashboard data reads are cached for 30 seconds. The dashboard currently uses the local MinIO endpoint and demo credentials configured in **dashboard.py**.

## Dashboard Demonstration

The preview below is populated with synthetic transaction data for illustration.

![Dashboard overview of store sales and anomaly monitoring](assets/dashboard-demo.png)

## Operations

Follow service logs when diagnosing startup or connectivity issues:

    docker compose logs -f kafka minio spark-master spark-worker

Stop and remove the Compose services:

    docker compose down

No persistent Docker volume is configured for MinIO. Data stored inside the MinIO container is therefore not retained when that container is removed.

## Current Scope and Limitations

- Transaction records are generated synthetic examples. The producer includes a CPF-shaped field in Bronze; Silver excludes it.
- The anomaly job is an unsupervised demonstration based only on transaction amount. A high-value cluster is not proof of fraud, and the output is not a validated risk score.
- There is no labeled training set, model evaluation, threshold calibration, model registry, or alert delivery.
- Silver, Gold, and anomaly outputs are batch jobs and overwrite their target locations. There is no incremental orchestration or automated refresh.
- The dashboard returns empty data frames when a read fails, so missing data and storage errors can appear similar in the UI.
- Kafka uses plaintext listeners, MinIO uses local demo credentials, and the Compose setup does not provide production access controls or durable storage.
- Python dependencies are not declared in a lock file. Producer dependencies are installed manually in the running Spark container.



## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for the full text.

## Attribution

Project author: Ricardo Ribeiro

LinkedIn: [Ricardo Ribeiro](https://www.linkedin.com/in/ricardo-ribeiro12)

# OpenAttribution: AdTech Data Pipeline

> A comprehensive Data Engineering project demonstrating an end-to-end attribution pipeline using **AWS, Airflow, Spark, and Docker.**

## Project Overview
This project simulates the core business logic of an AdTech Attribution Team. It simulates an **AWS EMR (Elastic MapReduce)** environment by using **Apache Spark** for processing and **MinIO** to mimic S3, effectively replacing legacy Hadoop HDFS. It ingests raw impression and conversion data, processes it, and outputs ROI metrics.

### 🏗️ High-Level Architecture
```mermaid
graph TD
    subgraph "CI/CD Build Pipeline"
        Git[Data Engineer] -->|Push| GitHub
        GitHub -->|Action| CI[Lint & Test]
        CI -->|Build| Docker[Docker Image]
        Docker -->|Deploy| K8s[Kubernetes]
    end

    subgraph "Data Pipeline"
        Gen[Data Generator] -->|S3| Raw[MinIO Raw]
        Raw -->|Trigger| Airflow
        Airflow -->|Submit| Spark
        Spark -->|Process| Logic[Attribution Logic]
        Logic -->|Parquet| Processed[MinIO Processed]
        Logic -->|JDBC| DB[Postgres]
        DB -->|Query| Metabase[BI Dashboard]
    end
```

## Tech Stack & Skills Demonstrated
| Component | Technology | Role |
| :--- | :--- | :--- |
| **Infrastructure** | **Docker & Docker Compose** | Complete containerized environment. |
| **Orchestration** | **Apache Airflow** | Scheduling and dependency management. |
| **Processing** | **Apache Spark (PySpark)** | Big Data processing and attribution logic. |
| **Storage** | **AWS S3 (MinIO)** | Object storage for Raw and Processed data. |
| **Language** | **Python** | Data generation script and DAG definition. |
| **Cloud SDK** | **Boto3** | Interaction with S3. |

## How It Works
1.  **Data Generation**: The `generate_mock_data` task creates realistic synthetic data using `Faker`:
    -   `impressions.json`: Ad views with user IDs, timestamps, and device info.
    -   `conversions.json`: Purchase events linked to users.
    -   Uploads directly to the `raw` bucket in MinIO (simulating AWS S3).
2.  **Orchestration**: Airflow triggers the pipeline daily.
3.  **Processing**: The `run_spark_attribution` task:
    -   Spins up a **Spark Driver** container.
    -   Submits the job to the **Spark Master**.
    -   Reads JSON data from S3.
    -   Performs a **Join** to link Conversions to the most recent Impression.
    -   Calculates ROI per Campaign.
    -   Writes Parquet files to the `processed` bucket.

## Setup & Run
### Prerequisites
- Docker & Docker Compose installed.

### Steps
1.  **Start the Infrastructure:**
    ```bash
    docker-compose up -d
    ```
    *Wait for all services (Airflow, MinIO, Spark) to become healthy.*

2.  **Access the UIs:**
    -   **Airflow:** [http://localhost:8081](http://localhost:8081) (User/Pass: `admin`/`admin`)
    -   **MinIO Console:** [http://localhost:9001](http://localhost:9001) (User/Pass: `minioadmin`/`minioadmin`)
    -   **Spark Master:** [http://localhost:8080](http://localhost:8080)

3.  **Run the Pipeline:**
    -   Go to Airflow UI.
    -   Enable the `attribution_pipeline` DAG.
    -   Trigger it manually to see it in action.

4.  **Verify Results:**
    Check the MinIO Console bucket `processed` to see the generated Parquet files.

## ☸️ Kubernetes & BI Deployment
We also support deploying to a local Kubernetes cluster (Minikube / Docker Desktop) with Metabase for Visualization.

### 1. Build the Project Image
```bash
docker build -t openattribution-pipeline:latest .
```

> **Note for K3s Users:**
> K3s cannot see your local Docker images by default. You must export and import it:
> ```bash
> # Save image to tar
> docker save openattribution-pipeline:latest -o pipeline.tar
>
> # Import into K3s
> sudo k3s ctr images import pipeline.tar
> ```
> *(If using **k3d**, run `k3d image import openattribution-pipeline:latest -c <cluster-name>`)

### 2. Deploy Manifests
```bash
kubectl apply -f k8s/all_resources.yaml
```

### 3. Access Services (Port Forwarding)
```bash
# Airflow (User: admin/admin)
kubectl port-forward svc/airflow 8080:8080 -n data-engineering

# Metabase (Setup Admin account -> Connect to Postgres)
kubectl port-forward svc/metabase 3000:3000 -n data-engineering
```

### 4. Configure Metabase
-   **Database Type**: PostgreSQL
-   **Host**: `postgres-bi`
-   **Port**: `5432`
-   **Database Name**: `bi_db`
-   **User/Pass**: `postgres` / `mysecretpassword`

## Project Structure
```
├── dags/
│   ├── pipeline_dag.py          # Airflow DAG definition
│   └── spark_jobs/
│       └── attribution_logic.py # PySpark logic
├── data_gen/
│   ├── generate_data.py         # Synthetic data generator
│   └── requirements.txt         # Generator dependencies
├── k8s/
│   └── all_resources.yaml       # Kubernetes Manifests
├── docker-compose.yaml          # Docker Compose definition
├── Dockerfile                   # K8s Image definition
└── README.md                    # This file
```


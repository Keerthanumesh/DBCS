
# Trade Data Engineering Pipeline

This repository implements a cloud-native ETL pipeline for ingesting, validating,
and storing trade data using Google Cloud technologies.

## Architecture
- **Producer**: Simulated trade generator
- **Messaging**: Google Pub/Sub
- **Processing**: Apache Beam (Dataflow compatible)
- **Storage**: BigQuery
- **Orchestration**: Airflow
- **IaC**: Terraform (stub)

## Validation Rules
- Reject trades with maturity date earlier than today
- Mark trades as expired if maturity date has passed
- Reject lower version than existing trade
- Replace trades with same version

## Repository Structure
```
producer/
  generate_trades.py
pipeline/
  beam_pipeline.py
airflow/
  trade_etl_dag.py
terraform/
  main.tf
docs/
  architecture.md
```

## Running Locally
This project is Dataflow-compatible but can be executed locally using Beam DirectRunner
(Pub/Sub and BigQuery require GCP credentials).

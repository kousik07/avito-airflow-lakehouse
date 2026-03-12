# Avito Lakehouse Pipeline

This project implements a Medallion Lakehouse architecture using:

- Apache Airflow
- Apache Spark (PySpark)
- Docker
- Parquet storage

## Architecture

Raw Data → Bronze → Silver → Gold

## Features

- Automated Airflow DAG
- PySpark transformations
- Dockerized environment
- Weekly scheduled pipeline
- CI/CD ready

## Run Project

docker compose up -d
# AWS Financial Fraud Analytics Lakehouse

An end-to-end Data Engineering project that implements a Medallion Architecture (Bronze, Silver, Gold) on AWS to process, transform, and analyze financial transaction data for fraud analytics.

The project demonstrates modern data engineering practices including data lake design, ETL development with PySpark, dimensional modeling, workflow orchestration, metadata management, and serverless SQL analytics using Amazon Athena.

---

## Project Overview

Financial institutions process millions of transactions every day and require scalable data pipelines to transform raw operational data into trusted analytical datasets.

This project simulates a production-grade financial fraud analytics platform by building an AWS-based Lakehouse architecture that:

- Ingests raw transaction and identity datasets into Amazon S3
- Implements a Medallion Architecture using AWS Glue
- Cleanses, standardizes and enriches transaction data
- Builds a Star Schema for analytical reporting
- Registers datasets in the AWS Glue Data Catalog
- Performs serverless analytics using Amazon Athena

---

## Dataset

**Source:** IEEE-CIS Fraud Detection Dataset (Kaggle)

The dataset contains:

- Financial transaction information
- Device information
- Email domains
- Card information
- Fraud indicators

The objective is to transform raw transactional data into analytics-ready datasets that support fraud investigation and business reporting.

---

# Architecture

<p align="center">
<img width="1007" height="357" alt="image" src="https://github.com/user-attachments/assets/d9eaa0fe-b87f-4c62-ab04-eec054e3f552" />
</p>

---

## Technology Stack

| Category | Technologies |
|-----------|-------------|
| Programming | Python, SQL |
| Big Data | Apache Spark (PySpark) |
| Cloud | Amazon S3, AWS Glue, Amazon Athena |
| Data Processing | AWS Glue ETL Jobs |
| Metadata | AWS Glue Data Catalog |
| Workflow | AWS Glue Workflows |
| Data Discovery | AWS Glue Crawlers |
| Storage Format | Apache Parquet |
| Architecture | Medallion Architecture |
| Data Modeling | Star Schema |

---

# Solution Architecture

```
Raw Data
    │
    ▼
Amazon S3 (Raw)
    │
    ▼
Bronze Layer
    │
    ▼
Silver Layer
    │
    ▼
Gold Layer
    │
    ▼
Glue Crawlers
    │
    ▼
Glue Data Catalog
    │
    ▼
Amazon Athena
```

---

# Medallion Architecture

## Bronze Layer

Purpose:

- Raw data ingestion
- Schema preservation
- Immutable source data

Datasets

- Transactions
- Identity

---

## Silver Layer

Purpose:

- Merge datasets
- Remove duplicate transactions
- Handle missing values
- Standardize categorical values
- Prepare curated analytical dataset

Key transformations

- Duplicate removal
- Null handling
- Data standardization
- Dataset enrichment

---

## Gold Layer

Purpose:

Build business-ready analytical datasets using dimensional modeling.

### Dimension Tables

- Dim_Date
- Dim_Device
- Dim_Email
- Dim_Card

### Fact Table

Fact_Transactions

---

# Star Schema

<p align="center">
<img width="955" height="633" alt="image" src="https://github.com/user-attachments/assets/b5ae2678-bb02-4e74-9949-a0280d786348" />
</p>

---

# ETL Workflow

The ETL pipeline is orchestrated using AWS Glue Workflows.

```
Raw
 ↓
Bronze Transactions
 ↓
Bronze Identity
 ↓
Silver Merge
 ↓
Silver Curated
 ↓
Gold Dimensions
 ↓
Gold Fact Table
```

---

# AWS Services Used

### Amazon S3

- Raw data storage
- Bronze layer
- Silver layer
- Gold layer

### AWS Glue

- Visual ETL
- PySpark ETL Jobs
- Workflow orchestration

### AWS Glue Crawlers

- Automatic schema discovery
- Table creation

### AWS Glue Data Catalog

- Metadata repository

### Amazon Athena

- Interactive SQL analytics
- Business reporting

---

# Data Model

| Table | Description |
|---------|------------|
| dim_date | Calendar dimension |
| dim_device | Device dimension |
| dim_email | Email dimension |
| dim_card | Card dimension |
| fact_transactions | Transaction fact table |

---

# Business Analytics

The warehouse supports analytical queries such as:

- Total transactions
- Fraud vs Non-fraud transactions
- Monthly transaction volume
- Monthly transaction amount
- Device category analysis
- Fraud by device category
- Email provider analysis
- Fraud trend analysis
- Card network distribution
- Average transaction amount

Complete SQL queries are available under:

```
athena_queries/
```

---

# Project Structure

```
Financial-Fraud-Lakehouse
│
├── architecture
├── athena_queries
├── glue_jobs
│   ├── bronze
│   ├── silver
│   └── gold
├── screenshots
└── README.md
```

---

# Skills Demonstrated

- Data Engineering
- ETL Pipeline Development
- PySpark
- SQL
- Amazon S3
- AWS Glue
- AWS Glue Workflows
- AWS Glue Crawlers
- AWS Glue Data Catalog
- Amazon Athena
- Medallion Architecture
- Dimensional Modeling
- Star Schema
- Apache Parquet

---

# Future Enhancements

- Incremental ETL processing
- Slowly Changing Dimensions (SCD Type 2)
- Data Quality Framework
- EventBridge scheduling
- CloudWatch monitoring
- SNS notifications
- Infrastructure as Code using Terraform
- Amazon QuickSight dashboards
- Machine Learning based fraud prediction

---

## Author

**Nithya Konda**

LinkedIn: https://linkedin.com/in/nithyakonda05

GitHub: https://github.com/nithya-konda

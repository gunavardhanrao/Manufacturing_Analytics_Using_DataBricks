
# Manufacturing Production & Quality Analytics Using Databricks

## 1. Project Overview

An end-to-end manufacturing analytics project developed using Databricks to monitor production performance, machine efficiency, product quality, and operational downtime.

The project implements a Medallion Architecture (Bronze, Silver, and Gold) using PySpark, Delta Lake, Auto Loader, and Lakeflow Spark Declarative Pipelines. The transformed data is used to build AI/BI dashboards that support manufacturing performance analysis and business decision-making.

The project also incorporates event-driven workflow orchestration, automated dashboard refresh, and a configured email subscription using Databricks Jobs.

---

## 2. Business Problem

Manufacturing organizations generate large volumes of operational data across production runs, machines, quality inspections, and downtime events.

Without a centralized analytical system, identifying production shortfalls, underperforming machines, quality issues, and operational inefficiencies can be challenging.

This project aims to transform raw manufacturing data into reliable and actionable insights through an integrated data engineering and analytics solution.

### Business Objectives

- Monitor actual production against expected production targets.
- Analyze production performance across factories, products, and product categories.
- Evaluate machine-level and production-line performance.
- Identify product defects and quality-related issues.
- Analyze downtime across machines and operational reasons.
- Automate data processing and dashboard refresh workflows.

---

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Databricks Free Edition | Development and execution platform |
| Python | Data transformation and processing |
| PySpark | Distributed data processing |
| Apache Spark | Data processing engine |
| Auto Loader | File-based data ingestion |
| Delta Lake | Data storage and management |
| Unity Catalog | Centralized data organization |
| Lakeflow Spark Declarative Pipelines | ETL pipeline development |
| Medallion Architecture | Layered data processing |
| Databricks AI/BI Dashboards | Visualization and business reporting |
| Databricks Jobs | Workflow orchestration and automation |
| GitHub | Version control and project documentation |

---

## 4. Dataset Overview

The project uses four manufacturing datasets covering machine information, production activities, quality inspections, and downtime events.

| Dataset | Number of Records | Description |
|---|---:|---|
| machines.csv | 12 | Machine and factory information |
| production.csv | 1,000 | Manufacturing production records |
| quality_inspections.csv | 1,000 | Product quality inspection records |
| machine_downtime.csv | 1,266 | Machine downtime events |
| **Total** | **3,278** | **Raw source records** |

The source CSV files are available in the [data](./data/) directory.

---

## 5. End-to-End Project Architecture

```mermaid
flowchart TD
    A[Manufacturing CSV Files] --> B[Unity Catalog Landing Volume]
    B --> C[Auto Loader]
    C --> D[Bronze Layer - Raw Data]
    D --> E[Silver Layer - Data Validation]
    E --> F[Valid Records]
    E --> G[Rejected Records]
    F --> H[Gold Layer - Business Aggregations]
    H --> I[Databricks AI/BI Dashboards]
    I --> J[Business Insights]
    B -. File Arrival Trigger .-> K[Databricks Jobs]
    K -. Orchestration .-> C
    K -. Dashboard Refresh .-> I
```

The architecture separates raw ingestion, data validation, business transformations, and reporting into dedicated layers to improve maintainability and traceability.

### Databricks Pipeline Architecture

![Pipeline Architecture](./screenshots/pipeline_architecture.png)

---

## 6. Data Storage and Organization

The manufacturing datasets are stored and managed using Unity Catalog.

- **Catalog:** manufacturing
- **Schema:** manufacturing_schema
- **Volume:** landing

Source data location:

```
/Volumes/manufacturing/manufacturing_schema/landing/
```

![Unity Catalog](./screenshots/unity_catalog.png)

---

## 7. Medallion Architecture Implementation

### Bronze Layer - Raw Data Ingestion

The Bronze layer ingests manufacturing CSV files using Databricks Auto Loader and PySpark.

Key implementations:

- File-based ingestion using the cloudFiles format.
- Preservation of raw source records.
- Streaming tables for all four source datasets.
- Addition of ingestion timestamps.
- Source file tracking using file metadata.
- Source-to-Bronze record count validation.
- Monitoring of rescued data.

The Bronze layer contains four streaming tables.

### Bronze Layer Validation

| Dataset | Source Records | Bronze Records |
|---|---:|---:|
| Machines | 12 | 12 |
| Production | 1,000 | 1,000 |
| Quality Inspections | 1,000 | 1,000 |
| Machine Downtime | 1,266 | 1,266 |
| **Total** | **3,278** | **3,278** |

All source record counts matched the Bronze layer counts, with no rescued records or missing ingestion metadata observed during validation.

![Bronze Validation](./screenshots/bronze_validation.png)

### Silver Layer - Data Cleaning and Validation

The Silver layer transforms raw manufacturing records into structured and validated datasets.

Key implementations:

- Data type conversions.
- Data standardization.
- Mandatory field validation.
- Duplicate record identification.
- Business rule validation.
- Separation of valid and rejected records.
- Rejection reason tracking.
- Rejection timestamp tracking.

Each source dataset is processed through three dedicated materialized views:

1. Validated records
2. Valid records
3. Rejected records

This results in 12 Silver-layer materialized views.

### Silver Layer Data Quality Results

| Dataset | Input Records | Valid Records | Rejected Records |
|---|---:|---:|---:|
| Machines | 12 | 12 | 0 |
| Production | 1,000 | 1,000 | 0 |
| Quality Inspections | 1,000 | 1,000 | 0 |
| Machine Downtime | 1,266 | 1,264 | 2 |
| **Total** | **3,278** | **3,276** | **2** |

Two machine downtime records were rejected because their downtime duration was zero.

The rejection reason was recorded as:

`INVALID_DOWNTIME_DURATION`

Rejected records are retained separately for auditing and investigation instead of being silently discarded.

![Silver Data Quality](./screenshots/silver_data_quality.png)

### Gold Layer - Business Transformations

The Gold layer transforms validated manufacturing records into aggregated datasets designed for analytical reporting.

Four business-oriented materialized views were developed.

| Gold Dataset | Analytical Purpose |
|---|---|
| Daily Production | Production trends and target achievement |
| Machine Performance | Machine-level operational performance |
| Quality Analysis | Product defects and inspection outcomes |
| Downtime Analysis | Machine downtime and operational reasons |

These datasets serve as the analytical foundation for the Databricks AI/BI dashboards.

### Medallion Layer Summary

| Layer | Data Objects |
|---|---:|
| Bronze | 4 |
| Silver | 12 |
| Gold | 4 |
| **Total** | **20** |

![Medallion Tables](./screenshots/medallion_tables.png)

---

## 8. Manufacturing Analytics Dashboards

A three-page Databricks AI/BI dashboard was developed to provide a consolidated view of manufacturing operations.

The dashboard includes 12 KPI cards, 12 analytical visualizations, and 10 filter controls across its three pages.

### 8.1 Production Overview

This dashboard focuses on manufacturing output, production targets, factory performance, and product-level production.

| Key Performance Indicator | Value |
|---|---:|
| Total Units Produced | 629.93K |
| Total Ideal Units | 716.03K |
| Output vs Ideal | 88.0% |
| Total Production Runs | 1,000 |

Analytical visualizations:

- Daily production trend
- Production by product category
- Factory-wise production
- Product-wise production

Filters:

- Production date
- Factory
- Product category

![Production Overview Dashboard](./dashboard/production_overview.png)

[View Production Overview PDF](./dashboard/production_overview.pdf)

### 8.2 Machine Performance

This dashboard evaluates machine productivity, operational performance, runtime, and downtime.

| Key Performance Indicator | Value |
|---|---:|
| Total Machines | 12 |
| Total Units Produced | 629.93K |
| Total Run Minutes | 431.93K |
| Total Downtime Minutes | 18.1K |

Analytical visualizations:

- Machine-wise production
- Machine performance percentage
- Production-line performance
- Machine-wise downtime

Filters:

- Factory
- Machine
- Production line

![Machine Performance Dashboard](./dashboard/machine_performance.png)

[View Machine Performance PDF](./dashboard/machine_performance.pdf)

### 8.3 Quality and Downtime Analysis

This dashboard focuses on product quality, defect distribution, and operational downtime.

| Key Performance Indicator | Value |
|---|---:|
| Total Inspected Units | 629.93K |
| Total Defective Units | 18.57K |
| Total Good Units | 611.35K |
| Defect Rate | 2.95% |

Analytical visualizations:

- Defects by product
- Defect type distribution
- Downtime by reason
- Machine-wise downtime

Filters:

- Product category
- Defect type
- Downtime reason
- Machine

![Quality and Downtime Dashboard](./dashboard/quality_downtime.png)

[View Quality and Downtime PDF](./dashboard/quality_downtime.pdf)

Note: The dashboard images and PDF exports are static representations of the interactive dashboards developed in Databricks.

---

## 9. Key Business Insights and Recommendations

### Production Performance

- Manufacturing operations achieved approximately 88% of their ideal production output.
- The production shortfall was approximately 86,100 units.
- Nashik Plant recorded the highest production volume.
- Electrical products contributed the highest production volume among the product categories.

**Recommendation:** Investigate production shortfalls across factories, machines, and product categories to identify the underlying operational constraints.

### Machine Performance

- Twelve machines contributed to manufacturing operations.
- Assembly-06 recorded the highest production volume.
- Packaging-11 recorded the highest machine downtime.
- Overall recorded downtime was approximately 18,100 minutes, equivalent to 302 hours.

**Recommendation:** Prioritize the investigation of high-downtime machines. Compare downtime duration, frequency, operational runtime, and maintenance requirements before making maintenance decisions.

### Product Quality

- Approximately 18,570 defective units were recorded.
- The overall defect rate was 2.95%.
- The corresponding quality yield was approximately 97.05%.
- Sensor Module recorded the highest absolute defect count among the products.

**Recommendation:** Investigate the defect types and product-level defect rates. Absolute defect counts should be evaluated alongside production volumes to identify products with disproportionately high quality issues.

### Downtime Analysis

Downtime events were analyzed across multiple operational reasons, including:

- Electrical faults
- Mechanical failures
- Material shortages
- Operator delays
- Preventive maintenance
- Tool changes

**Recommendation:** Separate planned maintenance from unplanned operational downtime and investigate avoidable downtime reasons to support operational improvements.

These recommendations represent potential improvement opportunities identified through descriptive analysis, rather than experimentally verified business outcomes.

---

## 10. Workflow Orchestration and Automation

A Databricks Job named `Manufacturing_ETL_Pipeline` was configured to orchestrate pipeline execution and dashboard refresh.

### Workflow Dependencies

```mermaid
flowchart LR
    A[File Arrival Trigger] --> B[Manufacturing SDP Pipeline]
    B --> C[Dashboard Refresh]
    C --> D[Configured Email Subscription]
```

The dashboard task depends on the successful completion of the manufacturing pipeline task.

![Workflow Dependencies](./screenshots/workflow_dependencies.png)

### File Arrival Trigger

The workflow is configured with a file arrival trigger that monitors the Unity Catalog landing volume.

When a qualifying file arrival is detected, the configured job is intended to initiate pipeline execution followed by dashboard refresh.

The current implementation requests a full pipeline refresh on each job execution.

![Workflow Trigger](./screenshots/workflow_trigger.png)

### Successful Workflow Execution

The workflow was manually triggered and successfully completed both the pipeline and dashboard tasks.

| Execution Metric | Result |
|---|---|
| Pipeline Task | Succeeded |
| Dashboard Task | Succeeded |
| Workflow Duration | 3 minutes 5 seconds |
| Overall Status | Succeeded |

![Successful Workflow Execution](./screenshots/workflow_successful_run.png)

A parameterized version of the workflow configuration is available in the [workflows](./workflows/) directory.

Personal email addresses and workspace-specific resource identifiers have been replaced with configurable variables.

The file arrival trigger and email subscription are configured; automatic trigger execution and email delivery have not been independently validated.

---

## 11. Repository Structure

```
Manufacturing_Analytics_Using_DataBricks/
│
├── data/
│   ├── machines.csv
│   ├── production.csv
│   ├── quality_inspections.csv
│   └── machine_downtime.csv
│
├── transformations/
│   ├── Bronze_manufacturing.py
│   ├── Silver_manufacturing_sdp.py
│   ├── gold_daily_production.py
│   ├── gold_machine_performance.py
│   ├── gold_quality_analysis.py
│   └── gold_downtime_analysis.py
│
├── dashboard/
│   ├── production_overview.pdf
│   ├── production_overview.png
│   ├── machine_performance.pdf
│   ├── machine_performance.png
│   ├── quality_downtime.pdf
│   └── quality_downtime.png
│
├── screenshots/
│   ├── unity_catalog.png
│   ├── medallion_tables.png
│   ├── pipeline_architecture.png
│   ├── bronze_validation.png
│   ├── silver_data_quality.png
│   ├── workflow_dependencies.png
│   ├── workflow_trigger.png
│   └── workflow_successful_run.png
│
├── workflows/
│   └── manufacturing_etl_job.yml
│
├── .gitignore
└── README.md
```

---

## 12. How to Reproduce the Project

### Prerequisites

- A Databricks workspace.
- Unity Catalog access.
- Lakeflow Spark Declarative Pipelines support.
- Access to Databricks AI/BI Dashboards.
- Access to Databricks Jobs and a SQL warehouse.

### Implementation Steps

1. Clone or download this repository.

```bash
git clone https://github.com/gunavardhanrao/Manufacturing_Analytics_Using_DataBricks.git
```

2. Create the manufacturing catalog and schema.
3. Create the landing volume and upload the four CSV datasets.
4. Import the Python transformation files into Databricks.
5. Configure a Lakeflow Spark Declarative Pipeline using the transformation files.
6. Execute the pipeline to create Bronze, Silver, and Gold data objects.
7. Review valid and rejected records to verify data quality.
8. Build AI/BI dashboards using the Gold-layer datasets and the provided dashboard previews as references.
9. Configure the Databricks Job with pipeline and dashboard task dependencies.
10. Configure the file arrival trigger and optional email subscription.
11. Execute the workflow and validate the resulting data and dashboard metrics.

The repository provides transformation source code, datasets, dashboard references, workflow configuration, and execution evidence. Workspace-specific resources and dashboards must be configured separately.

---

## 13. Current Limitations and Future Enhancements

The current implementation demonstrates an end-to-end manufacturing analytics workflow within a portfolio project environment.

Potential enhancements include:

- Implementing incremental pipeline execution instead of full refreshes for improved scalability.
- Adding referential integrity checks across manufacturing datasets.
- Enhancing schema evolution and malformed record handling.
- Improving duplicate handling and record-level auditability.
- Supporting new source files with dynamic filename patterns.
- Validating automated file arrival execution and notification delivery.
- Extending machine performance analysis with Overall Equipment Effectiveness (OEE) metrics.
- Introducing statistical process control for quality monitoring.
- Exploring predictive maintenance and production forecasting.
- Validating weighted KPI calculations across different aggregation levels.
- Implementing automated data quality tests and CI/CD practices.

---

## 14. Skills Demonstrated

- Business problem identification
- Manufacturing KPI analysis
- Data ingestion and transformation
- Python and PySpark
- Data cleaning and validation
- Medallion Architecture
- Delta Lake and Unity Catalog
- Lakeflow Spark Declarative Pipelines
- Business intelligence and dashboard development
- Data visualization and interpretation
- Workflow orchestration
- Business insight generation
- Technical documentation
- GitHub version control

---

## 15. Conclusion

This project demonstrates how raw manufacturing data can be transformed into structured, validated, and business-ready datasets using Databricks.

By combining data engineering, data quality management, business intelligence, and workflow orchestration, the solution provides a consolidated analytical view of manufacturing production, machine performance, product quality, and operational downtime.

The project highlights the practical application of data analytics and modern lakehouse technologies to support data-driven manufacturing decisions.

---

## Author

**Guna Vardhan Rao**

GitHub: [gunavardhanrao](https://github.com/gunavardhanrao)

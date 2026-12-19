# Azure Air Cargo & SLA Logistics Lakehouse

End-to-end Data Engineering project built on **Microsoft Azure** and **Azure Databricks** using the Medallion Architecture (Bronze, Silver, Gold).

## Business Problem
Monitoring live European air traffic around major cargo hubs, correlating flight congestion with real-time weather conditions, and identifying Customer Care SLA breach risks for priority cargo shipments.

## Target Tech Stack
- **Cloud:** Microsoft Azure (ADLS Gen2, Event Hubs, Azure Functions, Key Vault)
- **Data Platform:** Azure Databricks (PySpark, Databricks SQL, Delta Lake, Unity Catalog, Workflows)
- **CI/CD & Quality:** GitHub Actions, pytest
- **BI:** Power BI / Databricks Dashboards

## Architecture & Governance Screenshots

| View | Screenshot | What it shows |
| :--- | :--- | :--- |
| Azure Resource Group | ![Azure RG](docs/images/azure_rg.png) | `rg-aircargo-dev` in Sweden Central (Databricks, Event Hubs, Key Vault, Storage, Access Connector) |
| Workflow DAG | ![Workflow DAG](docs/images/workflow_dag.png) | End-to-end orchestration of `aircargo_lakehouse_pipeline` |
| Unity Catalog Lineage | ![UC Lineage](docs/images/uc_lineage.png) | Bronze -> Silver -> Gold flow up to `mart_route_kpi_summary` |
| PII Masking | ![PII Masking](docs/images/uc_pii_masking.png) | Column masking and GDPR/PII tags on `silver.cargo_manifests` |

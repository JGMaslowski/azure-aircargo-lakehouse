# Azure Air Cargo & SLA Logistics Lakehouse

End-to-end Data Engineering lakehouse built on **Microsoft Azure** and **Azure Databricks** following the **Medallion Architecture** (Bronze, Silver, Gold). The platform ingests live flight telemetry and batch cargo manifests to monitor European air cargo hubs, assess cold-chain and SLA breach risks, and estimate route-level CO2 emissions.

## Architecture Overview

```mermaid
flowchart LR
    subgraph Ingestion
        EH["Azure Event Hubs<br/>Flight telemetry stream"]
        ADLS["ADLS Gen2 Landing<br/>Manifests, weather & ref"]
    end

    subgraph Security
        KV["Azure Key Vault<br/>Secrets & credentials"]
    end

    subgraph Databricks["Azure Databricks (Unity Catalog & Delta Lake)"]
        B["Bronze Layer<br/>Stream & Auto Loader"]
        S["Silver Layer<br/>Dedup, DQ & PII masking"]
        G["Gold Layer<br/>Star Schema, H3 & ESG"]
    end

    subgraph BI
        PBI["Power BI<br/>KPIs & semantic model"]
    end

    EH --> B
    ADLS --> B
    KV -.-> Databricks
    B --> S
    S --> G
    G --> PBI

    classDef azure fill:#e8f4fc,stroke:#0078d4,color:#1f2328
    classDef layer fill:#eef2ff,stroke:#4f46e5,color:#1f2328
    class EH,ADLS,KV,PBI azure
    class B,S,G layer

    style Ingestion fill:#f6f8fa,stroke:#d0d7de,color:#1f2328
    style Security fill:#f6f8fa,stroke:#d0d7de,color:#1f2328
    style Databricks fill:#f6f8fa,stroke:#0078d4,color:#1f2328
    style BI fill:#f6f8fa,stroke:#d0d7de,color:#1f2328
```

## Key Features
- **Hybrid Ingestion:** Real-time flight telemetry streaming via **Azure Event Hubs** (`01`–`02`) combined with incremental batch ingestion using **Databricks Auto Loader** (`03`–`04`).
- **Data Quality & Quarantine Pattern:** Pure PySpark validation gates (`src/aircargo/data_quality.py`) that route invalid cargo manifests to a quarantine table with semicolon-separated `dq_error_reason` diagnostics and timestamps.
- **Data Governance (Unity Catalog):** End-to-end table/column lineage and GDPR-compliant **PII column masking** on `silver.cargo_manifests` (`shipper_email`, `consignee_phone`).
- **Gold Layer Analytics & ESG Metrics:**
  - **Star Schema:** `dim_aircraft`, `dim_airport`, `fact_cargo_shipments`, `fact_flight_telemetry_enriched`.
  - **H3 Spatial Corridor Risk (`mart_h3_corridor_risk`):** Weighted 0–100 risk score combining severe weather exposure, cold-chain sensitivity, and tracked cargo value.
  - **Route KPI & ESG (`mart_route_kpi_summary`):** Tiered shipment risk classification (`CRITICAL` / `HIGH` / `ELEVATED` / `STANDARD`) plus Jet A-1 fuel burn and CO2 emission estimates.
- **Orchestration & CI/CD:** Multi-branch **Databricks Workflows** DAG defined as code (`resources/aircargo_lakehouse_pipeline.yml`), **GitHub Actions** CI (`black`, `flake8`, `pytest` + `chispa`), and passwordless **Azure OIDC** verification.

## Tech Stack
- **Cloud & Security:** Microsoft Azure (ADLS Gen2, Event Hubs, Key Vault, Access Connector, OIDC)
- **Data Platform:** Azure Databricks (PySpark, Databricks SQL, Delta Lake, Auto Loader, Unity Catalog, Workflows)
- **Engineering & Quality:** Modular Python package (`src/aircargo`), `pytest`, `chispa`, `black`, `flake8`, GitHub Actions
- **BI & Analytics:** Power BI Desktop (Gold-layer semantic model)

## Repository Structure
```text
├── .github/workflows/       # CI (Black, Flake8, Pytest/Chispa) & Azure OIDC check
├── docs/images/             # Architecture, DAG, Lineage & PII Masking screenshots
├── notebooks/               # End-to-end Medallion notebooks (01_bronze -> 09_gold)
├── resources/               # Databricks Workflow DAG definition (YAML)
├── src/aircargo/            # Pure PySpark transformations, DQ quarantine & Gold KPIs
└── tests/                   # PySpark unit tests (pytest + chispa)
```

## Architecture & Governance Screenshots

| View | Screenshot | What it shows |
| :--- | :--- | :--- |
| Azure Resource Group | ![Azure RG](docs/images/azure_rg.png) | `rg-aircargo-dev` in Sweden Central (Databricks, Event Hubs, Key Vault, ADLS Gen2, Access Connector) |
| Workflow DAG | ![Workflow DAG](docs/images/workflow_dag.png) | End-to-end parallel orchestration of `aircargo_lakehouse_pipeline` |
| Unity Catalog Lineage | ![UC Lineage](docs/images/uc_lineage.png) | Bronze -> Silver -> Gold lineage up to `mart_route_kpi_summary` |
| PII Masking | ![PII Masking](docs/images/uc_pii_masking.png) | Column masking and GDPR/PII tags on `silver.cargo_manifests` |

## Running Tests Locally
```bash
pip install -r requirements-dev.txt
pip install -e .
black --check src tests
flake8 src tests
pytest
```

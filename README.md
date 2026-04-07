# Population Health Analytics Platform — Optum (UnitedHealth Group)

> Data engineering work from my time at Optum, a UnitedHealth Group subsidiary. Built large-scale PySpark pipelines for claims data processing and population health analytics serving 15M+ patient records.
>
> Note: All code in this repository has been sanitized and anonymized. No PHI, PII, proprietary business logic, or production credentials are present. Code is shared for portfolio purposes only.

## Key Results

| Metric | Value |
|--------|-------|
| Patient records processed | 15M+ |
| Claims processed annually | 200M+ |
| Data processing time reduction | 40% |
| Care gap identification coverage | 2M+ members |
| Compliance posture | HIPAA-compliant end-to-end |
| Pipeline reliability | 99.7% SLA (monitored via Azure Data Factory) |

---

## Overview

Optum's Population Health team manages one of the largest claims datasets in US healthcare. My role focused on building and maintaining the data pipelines that transform raw medical/pharmacy claims into analytics-ready population health metrics used by care management programs, actuarial teams, and clinical operations.

Core responsibilities:
- Designed PySpark ETL pipelines ingesting 200M+ claims records annually from payer feeds
- Built PHI anonymization layer ensuring HIPAA Safe Harbor compliance for analytics tables
- Engineered clinical features (chronic condition flags, risk scores, care gap indicators) used as inputs to population segmentation models
- Reduced end-to-end pipeline runtime by 40% through partition strategy optimization and broadcast join tuning
- Enabled care gap identification for 2M+ members, feeding downstream outreach programs

---

## Architecture

```
Claims Ingestion
      │
      ▼
PHI Anonymization               ← Member ID hashing, direct identifier removal
      │                            HIPAA Safe Harbor de-identification
      ▼
Clinical Feature Engineering    ← Diagnosis code categorization (ICD-10 groupers)
      │                            Procedure code mapping (CPT/HCPCS)
      │                            Utilization metrics, chronic condition flags
      ▼
Population Segmentation         ← K-means clustering on risk/utilization features
      │                            Cohort assignment, risk stratification
      ▼
Reporting & Dashboards          ← Tableau dashboards for clinical ops
                                   Azure Data Lake parquet exports
                                   Care gap outreach lists (anonymized)
```

### Component Details

**Claims Ingestion**
Raw claims files (EDI 837, flat files) land in Azure Data Lake Storage Gen2. Azure Data Factory pipelines trigger PySpark jobs on Azure HDInsight (Hadoop/Spark cluster) when new files arrive.

**PHI Anonymization**
The first transformation stage applies HIPAA Safe Harbor de-identification: member IDs are replaced with salted SHA-256 hashes tied to the analytics run date, dates are generalized to year/quarter, geographic data is truncated to 3-digit ZIP, and all 18 HIPAA direct identifiers are removed before data reaches any analytics table.

**Clinical Feature Engineering**
ICD-10 diagnosis codes are mapped to Clinical Classification Software (CCS) categories. CPT/HCPCS procedure codes identify preventive care encounters used for care gap detection. Per-member aggregations (total claims, spend, provider diversity, care utilization rates) are computed via PySpark window functions and groupBy operations.

**Population Segmentation**
A scikit-learn K-means model segments the member population into 4–6 risk/utilization cohorts. Segments inform care management prioritization: high-risk, high-utilization members are flagged for proactive outreach.

**Reporting**
Final analytics tables are written to Azure Data Lake as Parquet, registered in Hive metastore, and exposed to Tableau via JDBC. Care gap outreach lists are extracted as CSVs for clinical operations teams.

---

## HIPAA Compliance

The pipeline implements HIPAA Safe Harbor de-identification (45 CFR §164.514(b)):

| Identifier Category | Treatment |
|--------------------|-----------|
| Member names | Removed at ingestion |
| Member IDs / MRNs | Replaced with salted SHA-256 hash |
| Dates (DOB, service dates) | Generalized to year/quarter; ages >89 binned |
| Geographic data | Truncated to 3-digit ZIP prefix |
| Phone / fax / email | Removed at ingestion |
| SSN / account numbers | Removed at ingestion |
| All other direct identifiers | Removed per §164.514(b)(2) list |

Key implementation principles:
- PHI never touches analytics tables — anonymization runs before any aggregation
- Hashing uses per-run salts stored in Azure Key Vault; salt rotation prevents re-linkage across runs
- All data access is audit-logged via Azure Monitor
- Development and testing use fully synthetic data only

---

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Compute | Apache Spark (PySpark 3.4), Azure HDInsight |
| Storage | Azure Data Lake Storage Gen2, Hive Metastore |
| Orchestration | Azure Data Factory |
| Data formats | Parquet, ORC, CSV |
| Languages | Python (PySpark), HiveQL, SQL |
| Visualization | Tableau |
| Feature Engineering | Pandas, NumPy, scikit-learn |
| Infrastructure | Azure (HDInsight, ADF, ADLS Gen2, Key Vault) |

---

## Project Structure

```
optum-health-analytics/
├── src/
│   ├── claims_processor.py          # PySpark claims ETL + PHI anonymization
│   ├── feature_engineering.py       # Clinical feature derivation
│   ├── care_gap_detector.py         # Preventive care gap identification
│   └── utils/
│       ├── icd10_mapper.py          # ICD-10 → CCS category mapping
│       └── phi_utils.py             # Hashing utilities
├── notebooks/
│   └── population_segmentation.ipynb  # K-means segmentation analysis
├── sql/
│   ├── care_gaps_summary.sql        # Hive SQL for care gap reporting
│   └── member_utilization.sql       # Utilization metrics query
├── requirements.txt
└── README.md
```

---

## Setup (Local Development / Testing)

Local development uses synthetic data only. PySpark runs in local mode.

```bash
# Install dependencies
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Run claims processor on synthetic data
python -m src.claims_processor \
  --input data/synthetic/claims_sample.parquet \
  --output data/output/ \
  --run-date 2024-01-15

# Run segmentation notebook
jupyter notebook notebooks/population_segmentation.ipynb
```

For production runs on Azure HDInsight, jobs are submitted via Azure Data Factory pipelines using `spark-submit` with cluster-specific configuration.

---

## Background

This work was part of Optum's broader Population Health Management initiative, which uses data-driven insights to proactively identify members who would benefit from care management programs. The pipelines I built feed directly into clinical outreach workflows, enabling care coordinators to prioritize interventions for high-risk, high-needs members — measurably improving care gap closure rates.

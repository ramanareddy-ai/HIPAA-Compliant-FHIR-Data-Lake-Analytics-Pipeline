# HIPAA-Compliant FHIR Data Lakehouse

A production-grade, multi-layer healthcare data lakehouse on AWS built for senior data engineering roles in healthcare. Demonstrates real skills recruiters look for: **HIPAA compliance**, **FHIR R4**, **ICD-10-CM / LOINC / SNOMED CT**, **Kafka streaming**, **Airflow orchestration**, **dbt transformations**, and **Terraform IaC**.

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     EHR / Clearinghouse / Lab / Pharmacy                    │
└─────────────────────┬───────────────────────────────────────────────────────┘
                      │ FHIR R4 (Patient, Claim, Observation, MedicationRequest)
                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                     AWS MSK (Managed Kafka)  TLS + SASL/SCRAM               │
│  Topics: fhir.patients · fhir.claims · fhir.observations · fhir.medications │
│  KMS envelope encryption on all PHI messages                                │
└─────────────────────┬───────────────────────────────────────────────────────┘
                      │ S3 Sink Consumer (PyArrow → Iceberg Parquet)
                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  🟫 BRONZE LAYER  s3://hipaa-lakehouse-bronze/fhir/{resource_type}/         │
│  Raw FHIR JSON · KMS encrypted · Versioned · PHI restricted                 │
│  Glue Crawler → Glue Data Catalog · Lake Formation column-level security    │
└─────────────────────┬───────────────────────────────────────────────────────┘
                      │ AWS Glue ETL (Spark/Python) · Airflow-orchestrated
                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  🟪 SILVER LAYER  s3://hipaa-lakehouse-silver/fhir/{resource_type}/         │
│  Schema-enforced Parquet · ICD-10/LOINC/SNOMED validated · PHI tagged       │
│  dbt incremental models · Data quality rules (Glue DQ)                      │
└─────────────────────┬───────────────────────────────────────────────────────┘
                      │ dbt table models · Safe Harbor de-identification
                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│  🟡 GOLD LAYER    s3://hipaa-lakehouse-gold/                                 │
│  De-identified analytics Parquet · Redshift Spectrum external tables        │
│  Materialized views · Small cell suppression (n<11)                         │
└─────────────────────┬───────────────────────────────────────────────────────┘
                      │ Redshift Serverless · Analyst read-only access
                      ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│              Analytics: Redshift Serverless (Enhanced VPC routing)           │
│              BI Tools · Population Health Dashboards · Grafana               │
└─────────────────────────────────────────────────────────────────────────────┘
```

## Stack

| Component | Technology | Purpose |
|---|---|---|
| **Streaming** | AWS MSK (Apache Kafka 3.5) | Real-time FHIR event ingestion |
| **Storage** | AWS S3 + Apache Iceberg | Bronze/Silver/Gold lakehouse layers |
| **Catalog** | AWS Glue Data Catalog | Schema registry + data lineage |
| **ETL** | AWS Glue (Spark 3.4) | Bronze → Silver transformations |
| **Orchestration** | Apache Airflow (MWAA 2.8) | Pipeline scheduling & monitoring |
| **Transformations** | dbt-core 1.7 + dbt-redshift | Silver → Gold models with lineage |
| **Analytics** | Redshift Serverless | SQL analytics on Gold layer |
| **IaC** | Terraform ≥ 1.6 | All AWS infrastructure as code |
| **Encryption** | AWS KMS + AES-256-GCM | PHI envelope encryption |
| **Auth** | AWS Cognito (OAuth 2.0) + IAM | Authentication + RBAC |
| **Audit** | CloudTrail + CloudWatch | HIPAA §164.312(b) audit controls |
| **Compliance** | Lake Formation | Column-level PHI access control |

## HIPAA Controls Implemented

| HIPAA Requirement | Implementation |
|---|---|
| §164.312(a)(1) Access Control | IAM roles + Lake Formation RBAC + Cognito OAuth 2.0 |
| §164.312(a)(2)(i) Unique User ID | Cognito user pool, MFA enforced |
| §164.312(a)(2)(iv) Encryption/Decryption | KMS envelope encryption (AES-256-GCM) |
| §164.312(b) Audit Controls | CloudTrail + CloudWatch + S3 audit bucket (7yr retention) |
| §164.312(c)(1) Integrity | S3 versioning + Glue DQ validation + SASL/SCRAM Kafka |
| §164.312(e)(1) Transmission Security | TLS everywhere; VPC endpoints (no public internet) |
| §164.312(e)(2)(ii) Encryption in Transit | MSK TLS 1.2+, S3 HTTPS-only bucket policies |
| §164.514(b) De-identification | HIPAA Safe Harbor: 18 identifiers removed in Gold layer |
| §164.528 Accounting of Disclosures | Daily PHI access audit report DAG |

## Clinical Coding Systems

- **ICD-10-CM** — Diagnosis codes on all claims (`hl7.org/fhir/sid/icd-10-cm`)
- **LOINC** — Lab observation codes (`loinc.org`) — 29 common panels seeded
- **SNOMED CT** — Clinical terminology for routes, body sites, methods
- **RxNorm** — Medication codes (`nlm.nih.gov/research/umls/rxnorm`)
- **CPT-4** — Procedure codes on professional claims
- **HCPCS** — CMS procedure and supply codes
- **NPI** — National Provider Identifier (10-digit)
- **NDC** — National Drug Code (pharmacy dispensing)

## Project Structure

```
├── terraform/               # Infrastructure as Code
│   ├── main.tf              # Root module — orchestrates all submodules
│   ├── modules/
│   │   ├── networking/      # VPC, private subnets, VPC endpoints, flow logs
│   │   ├── security/        # KMS, Cognito, IAM, Lake Formation, CloudTrail, Config
│   │   ├── storage/         # S3 Bronze/Silver/Gold/Audit + encryption + lifecycle
│   │   ├── compute/         # MSK Kafka, Glue ETL jobs/crawlers, MWAA Airflow
│   │   └── analytics/       # Redshift Serverless, Glue DQ rules, CloudWatch alarms
│
├── ingestion/               # Data ingestion layer
│   ├── fhir/models/         # FHIR R4 Python dataclasses (Patient, Claim, Obs, Med)
│   └── kafka/
│       ├── producers/       # PHI-encrypting Kafka producers (one per FHIR resource)
│       └── consumers/       # S3 Iceberg sink consumer (exactly-once, DLQ handling)
│
├── airflow/dags/            # Airflow orchestration DAGs
│   ├── fhir_ingestion_pipeline.py   # Hourly Bronze→Silver→Gold pipeline
│   └── phi_audit_report_dag.py      # Daily HIPAA §164.528 audit report
│
├── dbt/                     # dbt transformation models
│   ├── models/
│   │   ├── bronze/          # Views over Glue Catalog Iceberg tables
│   │   ├── silver/          # Incremental models: validate, normalize, tag PHI
│   │   └── gold/            # Table models: de-identified analytics-ready data
│   ├── macros/              # phi_token(), suppress_small_cells(), icd10_chapter()
│   ├── tests/               # Custom dbt tests: PHI in Gold, ICD-10/LOINC validation
│   └── seeds/               # LOINC reference table (29 common codes)
│
├── security/                # HIPAA security utilities
│   ├── phi_encryptor.py     # AES-256-GCM envelope encryption via KMS
│   ├── audit_logger.py      # Multi-destination PHI access audit logger
│   └── rbac.py              # OAuth 2.0 + IAM role-based access control
│
├── scripts/
│   ├── generate_synthetic_data.py   # Synthetic FHIR data with real codes
│   ├── localstack_init.sh           # Local AWS resource setup
│   └── sql/init_schemas.sql         # PostgreSQL schema (mirrors Redshift)
│
├── .github/workflows/ci.yml # CI: lint, security scan, pytest, dbt compile, tfsec
└── docker-compose.yml        # Local dev: Kafka, PostgreSQL, LocalStack, Airflow
```

## Quick Start (Local Development)

### Prerequisites
- Docker Desktop ≥ 4.28
- Python 3.11+
- Terraform ≥ 1.6

### 1. Start local services

```bash
# Clone and configure
cp .env.example .env

# Start core services (Kafka + PostgreSQL + LocalStack)
docker compose up -d

# Initialize AWS resources (S3, KMS, CloudWatch)
# LocalStack auto-runs scripts/localstack_init.sh on startup

# Verify topics created
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:9092 --list
```

### 2. Generate synthetic FHIR data

```bash
pip install -r requirements.txt

# Generate 500 synthetic patients with ICD-10, LOINC, RxNorm codes
python scripts/generate_synthetic_data.py \
  --patients 500 \
  --output-dir ./data/synthetic

# Output: patients.ndjson, claims.ndjson, observations.ndjson, medications.ndjson
```

### 3. Run the data pipeline

```bash
# Start Airflow
docker compose --profile airflow up -d

# Access Airflow UI: http://localhost:8081
# Credentials: admin / hipaa_admin_change_me (set in .env)

# Trigger the pipeline manually
docker compose exec airflow-webserver \
  airflow dags trigger fhir_ingestion_pipeline
```

### 4. Run dbt models

```bash
cd dbt
dbt deps
dbt seed          # Load LOINC reference data
dbt run           # Run all Bronze/Silver/Gold models
dbt test          # Run tests including PHI/ICD-10/LOINC validation
dbt docs generate && dbt docs serve   # View lineage DAG
```

### 5. Query analytics data

```bash
# PostgreSQL (mirrors Redshift locally)
psql postgresql://hipaa_admin:hipaa_dev_password_change_me@localhost:5432/hipaa_dev

-- Gold layer: de-identified analytics
SELECT gender, age_band, risk_tier, AVG(total_charges_usd)
FROM gold.patient_analytics
GROUP BY 1, 2, 3
ORDER BY 4 DESC;

-- ICD-10 claims by chapter
SELECT icd10_chapter, COUNT(*) AS claims, SUM(total_charge_amount_clean) AS total_charges
FROM silver.fhir_claims
GROUP BY 1 ORDER BY 2 DESC;
```

## Infrastructure Deployment (AWS)

```bash
cd terraform

# Copy and fill in your values
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars: aws_account_id, admin_role_arn, etc.

terraform init
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars

# Outputs include:
#   bronze_bucket_name, silver_bucket_name, gold_bucket_name
#   msk_bootstrap_brokers (sensitive)
#   redshift_workgroup_endpoint (sensitive)
#   mwaa_webserver_url
#   cognito_user_pool_id
```

## Data Lineage

dbt lineage graph:

```
fhir.patients (Kafka) ─── bronze_fhir_patients ─── silver_fhir_patients ──┐
fhir.claims   (Kafka) ─── bronze_fhir_claims   ─── silver_fhir_claims   ──┤──► gold_patient_analytics
fhir.obs      (Kafka) ─── bronze_fhir_obs      ─── silver_fhir_obs      ──┤    gold_claims_summary
fhir.meds     (Kafka) ─── bronze_fhir_meds     ─── silver_fhir_meds     ──┘    gold_lab_trends
                                                          ▲
                                                    seed_loinc_reference
```

Run `dbt docs serve` for the interactive lineage visualization.

## Key Design Decisions

**Why Apache Iceberg over Delta Lake?**
Iceberg provides native AWS Glue Data Catalog integration with time-travel, schema evolution, and hidden partitioning. Redshift Spectrum supports Iceberg directly without a manifest refresh step.

**Why envelope encryption over S3 SSE-KMS alone?**
S3 SSE-KMS encrypts at rest, but the Kafka message (in transit, in memory) would be plaintext. Envelope encryption encrypts the FHIR payload before it leaves the producer, ensuring PHI is never exposed even if Kafka is compromised.

**Why Safe Harbor over Expert Determination?**
Safe Harbor provides a documented, reproducible checklist that auditors and compliance teams can verify without statistical expertise. Expert Determination requires a qualified statistician and is harder to audit.

**Why Cognito over custom auth?**
Cognito provides MFA, Advanced Security Mode (risk-based auth), and managed token rotation — all required for HIPAA technical safeguards — without building a custom auth system.

## Security Notes

- All PHI in Bronze/Silver is encrypted at rest (KMS SSE) and in transit (TLS)
- Gold layer contains only de-identified data — HIPAA Safe Harbor §164.514(b)
- Bucket policies deny all unencrypted PUT operations
- VPC endpoints prevent PHI data from traversing the public internet
- CloudTrail logs all S3 object-level operations on PHI buckets (7-year retention)
- Lake Formation enforces column-level access control — analysts cannot read PHI columns

---

*This project uses entirely synthetic data. No real patient information is included.*

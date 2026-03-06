-- HIPAA Data Lakehouse - PostgreSQL Schema Initialization
-- Mirrors the Redshift schema for local development
-- Run once on postgres-dw container startup

-- ─── Schemas ──────────────────────────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS audit;

-- ─── RBAC: Roles ──────────────────────────────────────────────────────────────
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'data_engineer_role') THEN
        CREATE ROLE data_engineer_role;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analyst_role') THEN
        CREATE ROLE analyst_role;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'auditor_role') THEN
        CREATE ROLE auditor_role;
    END IF;
END
$$;

-- Data engineers: bronze + silver read/write, gold read
GRANT USAGE ON SCHEMA bronze TO data_engineer_role;
GRANT USAGE ON SCHEMA silver TO data_engineer_role;
GRANT USAGE ON SCHEMA gold   TO data_engineer_role;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA bronze TO data_engineer_role;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA silver TO data_engineer_role;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO data_engineer_role;

-- Analysts: gold read-only (de-identified data)
GRANT USAGE ON SCHEMA gold TO analyst_role;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO analyst_role;
-- Explicitly DENY PHI schemas to analysts
REVOKE ALL ON SCHEMA bronze FROM analyst_role;
REVOKE ALL ON SCHEMA silver FROM analyst_role;

-- Auditors: audit schema read only
GRANT USAGE ON SCHEMA audit TO auditor_role;
GRANT SELECT ON ALL TABLES IN SCHEMA audit TO auditor_role;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO auditor_role;

-- ─── Audit Schema Tables ──────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS audit.phi_access_events (
    event_id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    timestamp           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    user_id             VARCHAR(256) NOT NULL,
    role_arn            VARCHAR(256),
    action              VARCHAR(32) NOT NULL,
    resource_type       VARCHAR(64) NOT NULL,
    resource_ids        TEXT[],
    phi_fields_accessed TEXT[],
    record_count        INTEGER DEFAULT 0,
    data_layer          VARCHAR(32) NOT NULL,
    purpose             VARCHAR(64) NOT NULL,
    business_justification TEXT,
    source_ip           INET,
    aws_region          VARCHAR(32),
    service_name        VARCHAR(128),
    session_id          UUID,
    success             BOOLEAN DEFAULT TRUE,
    error_message       TEXT,
    environment         VARCHAR(32) DEFAULT 'dev'
);

CREATE INDEX idx_phi_access_events_user ON audit.phi_access_events (user_id);
CREATE INDEX idx_phi_access_events_ts ON audit.phi_access_events (timestamp);
CREATE INDEX idx_phi_access_events_resource ON audit.phi_access_events (resource_type, action);

CREATE TABLE IF NOT EXISTS audit.daily_phi_access_report (
    id                  BIGSERIAL PRIMARY KEY,
    report_date         DATE NOT NULL,
    event_source        VARCHAR(128),
    event_name          VARCHAR(128),
    user_identity_arn   VARCHAR(256),
    source_ip_address   INET,
    aws_region          VARCHAR(32),
    request_parameters  TEXT,
    access_count        INTEGER,
    first_access        TIMESTAMPTZ,
    last_access         TIMESTAMPTZ,
    unauthorized_access_flag BOOLEAN DEFAULT FALSE
);

-- ─── Silver Schema Stubs ───────────────────────────────────────────────────────
-- These mirror what dbt will create; used for testing locally

CREATE TABLE IF NOT EXISTS silver.fhir_patients (
    patient_id          VARCHAR(64) PRIMARY KEY,
    mrn                 VARCHAR(64),                -- PHI
    family_name         VARCHAR(256),               -- PHI
    gender_normalized   VARCHAR(16),
    birth_date          DATE,                       -- PHI
    age_years           INTEGER,
    age_band            VARCHAR(16),
    phi_token           VARCHAR(64) NOT NULL,
    active              BOOLEAN DEFAULT TRUE,
    source_system       VARCHAR(64),
    has_valid_birth_date BOOLEAN,
    has_mrn             BOOLEAN,
    ingested_at         TIMESTAMPTZ,
    produced_at         TIMESTAMPTZ,
    updated_at          TIMESTAMPTZ DEFAULT NOW(),
    partition_date      DATE
);

CREATE TABLE IF NOT EXISTS silver.fhir_claims (
    claim_id                VARCHAR(64) PRIMARY KEY,
    patient_id              VARCHAR(64) NOT NULL,
    provider_npi            VARCHAR(10),
    service_date            DATE,
    service_date_end        DATE,
    service_year            INTEGER,
    service_month           INTEGER,
    service_quarter         INTEGER,
    icd10_primary_code      VARCHAR(16),
    icd10_primary_description VARCHAR(512),
    icd10_chapter           VARCHAR(128),
    diagnoses_json          TEXT,
    procedures_json         TEXT,
    items_json              TEXT,
    total_charge_amount_clean DECIMAL(12,2),
    claim_status            VARCHAR(32),
    source_system           VARCHAR(64),
    has_valid_icd10         BOOLEAN,
    has_valid_npi           BOOLEAN,
    ingested_at             TIMESTAMPTZ,
    produced_at             TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ DEFAULT NOW(),
    partition_date          DATE
);

CREATE TABLE IF NOT EXISTS silver.fhir_observations (
    observation_id          VARCHAR(64) PRIMARY KEY,
    patient_id              VARCHAR(64) NOT NULL,
    encounter_id            VARCHAR(64),
    loinc_code              VARCHAR(16),
    loinc_display           VARCHAR(256),
    lab_category            VARCHAR(64),
    obs_status              VARCHAR(32),
    effective_datetime      TIMESTAMPTZ,
    value_numeric           DECIMAL(18,4),
    value_unit              VARCHAR(32),
    value_string            VARCHAR(256),
    interpretation_code     VARCHAR(8),
    interpretation_display  VARCHAR(32),
    is_abnormal             BOOLEAN,
    ref_range_low           DECIMAL(18,4),
    ref_range_high          DECIMAL(18,4),
    source_system           VARCHAR(64),
    ingested_at             TIMESTAMPTZ,
    updated_at              TIMESTAMPTZ DEFAULT NOW()
);

-- ─── Gold Schema Stubs ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS gold.patient_analytics (
    patient_token           VARCHAR(64) PRIMARY KEY,  -- de-identified
    gender                  VARCHAR(16),
    age_band                VARCHAR(16),
    source_system           VARCHAR(64),
    total_claims            INTEGER DEFAULT 0,
    active_claim_years      INTEGER DEFAULT 0,
    total_charges_usd       DECIMAL(15,2) DEFAULT 0,
    avg_charge_per_claim_usd DECIMAL(12,2) DEFAULT 0,
    primary_condition_category VARCHAR(128),
    unique_diagnoses_count  INTEGER DEFAULT 0,
    has_endocrine_dx        SMALLINT DEFAULT 0,
    has_cardiovascular_dx   SMALLINT DEFAULT 0,
    has_respiratory_dx      SMALLINT DEFAULT 0,
    has_behavioral_dx       SMALLINT DEFAULT 0,
    total_lab_results       INTEGER DEFAULT 0,
    abnormal_lab_results    INTEGER DEFAULT 0,
    abnormal_lab_rate       DECIMAL(6,4) DEFAULT 0,
    latest_hba1c            DECIMAL(8,2),
    latest_creatinine       DECIMAL(8,2),
    latest_ldl              DECIMAL(8,2),
    latest_hemoglobin       DECIMAL(8,2),
    risk_tier               VARCHAR(16),
    updated_at              TIMESTAMPTZ,
    gold_created_at         TIMESTAMPTZ DEFAULT NOW()
);

-- Grant appropriate permissions
GRANT SELECT ON gold.patient_analytics TO analyst_role;
GRANT SELECT ON gold.patient_analytics TO auditor_role;
REVOKE ALL ON silver.fhir_patients FROM analyst_role;
REVOKE ALL ON silver.fhir_claims FROM analyst_role;
REVOKE ALL ON silver.fhir_observations FROM analyst_role;

COMMENT ON COLUMN gold.patient_analytics.patient_token IS
    'Pseudonymized patient identifier - NOT real MRN. HIPAA Safe Harbor §164.514(b)';

SELECT 'HIPAA Data Lakehouse schemas initialized successfully.' AS status;

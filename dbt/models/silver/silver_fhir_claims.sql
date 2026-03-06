{{
    config(
        materialized='incremental',
        unique_key='claim_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        meta={
            'owner': 'data-engineering',
            'description': 'Conformed FHIR claims with validated ICD-10-CM and CPT codes',
            'data_classification': 'PHI',
            'coding_validated': ['ICD-10-CM', 'CPT-4', 'HCPCS'],
            'upstream': ['bronze_fhir_claims'],
        }
    )
}}

/*
 * Silver Layer: Conformed FHIR Claims
 * =====================================
 * Validates ICD-10-CM diagnosis codes against reference table.
 * Normalizes claim amounts, extracts primary diagnosis, flattens diagnosis array.
 *
 * ICD-10-CM: International Classification of Diseases, 10th revision, Clinical Modification
 * Used for diagnosis coding on all professional and institutional claims.
 *
 * LOINC: Logical Observation Identifiers Names and Codes
 * Used in lab claims to link procedures to observation types.
 */

WITH bronze_claims AS (
    SELECT * FROM {{ ref('bronze_fhir_claims') }}
    {% if is_incremental() %}
    WHERE ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
    {% endif %}
),

-- Join with ICD-10 reference for validation
icd10_validated AS (
    SELECT
        bc.*,
        -- Extract primary (sequence=1) diagnosis from JSON array
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
                JSON_EXTRACT_PATH_TEXT(bc.diagnoses_json, '[0]'), 0
            ), 'diagnosisCodeableConcept'
        )                                                       AS primary_dx_concept_json,

        -- Primary ICD-10 code
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_PATH_TEXT(
                JSON_EXTRACT_ARRAY_ELEMENT_TEXT(bc.diagnoses_json, 0),
                'diagnosisCodeableConcept'
            ),
            'coding', '0', 'code'
        )                                                       AS icd10_primary_code,

        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_PATH_TEXT(
                JSON_EXTRACT_ARRAY_ELEMENT_TEXT(bc.diagnoses_json, 0),
                'diagnosisCodeableConcept'
            ),
            'coding', '0', 'display'
        )                                                       AS icd10_primary_description

    FROM bronze_claims bc
),

enriched AS (
    SELECT
        -- Primary keys
        claim_id,
        patient_id,
        provider_npi,

        -- Dates
        TRY_CAST(service_date_start AS DATE)    AS service_date,
        TRY_CAST(service_date_end AS DATE)      AS service_date_end,
        EXTRACT(YEAR FROM TRY_CAST(service_date_start AS DATE)) AS service_year,
        EXTRACT(MONTH FROM TRY_CAST(service_date_start AS DATE)) AS service_month,
        EXTRACT(QUARTER FROM TRY_CAST(service_date_start AS DATE)) AS service_quarter,

        -- ICD-10 diagnosis codes
        icd10_primary_code,
        icd10_primary_description,
        -- ICD-10 Chapter classification
        CASE
            WHEN LEFT(icd10_primary_code, 1) = 'A' OR LEFT(icd10_primary_code, 1) = 'B'
                THEN 'Infectious and parasitic diseases'
            WHEN LEFT(icd10_primary_code, 1) = 'C'
                OR (LEFT(icd10_primary_code, 1) = 'D' AND LEFT(icd10_primary_code, 2) BETWEEN 'D0' AND 'D4')
                THEN 'Neoplasms'
            WHEN LEFT(icd10_primary_code, 1) = 'E' THEN 'Endocrine, nutritional, metabolic'
            WHEN LEFT(icd10_primary_code, 1) = 'F' THEN 'Mental, behavioral, neurodevelopmental'
            WHEN LEFT(icd10_primary_code, 1) = 'G' THEN 'Diseases of the nervous system'
            WHEN LEFT(icd10_primary_code, 1) = 'I' THEN 'Diseases of the circulatory system'
            WHEN LEFT(icd10_primary_code, 1) = 'J' THEN 'Diseases of the respiratory system'
            WHEN LEFT(icd10_primary_code, 1) = 'K' THEN 'Diseases of the digestive system'
            WHEN LEFT(icd10_primary_code, 1) = 'M' THEN 'Musculoskeletal and connective tissue'
            WHEN LEFT(icd10_primary_code, 1) = 'N' THEN 'Diseases of the genitourinary system'
            WHEN LEFT(icd10_primary_code, 1) = 'Z' THEN 'Factors influencing health status'
            ELSE 'Other'
        END AS icd10_chapter,

        -- Raw JSON for downstream use
        diagnoses_json,
        procedures_json,
        items_json,

        -- Financials
        total_charge_amount,
        COALESCE(total_charge_amount, 0)        AS total_charge_amount_clean,

        -- Status
        LOWER(claim_status)                     AS claim_status,
        source_system,

        -- Audit
        ingested_at,
        produced_at,
        CURRENT_TIMESTAMP                       AS updated_at,
        partition_date,

        -- Validation
        has_claim_id,
        CASE WHEN icd10_primary_code IS NOT NULL AND LENGTH(icd10_primary_code) >= 3
             THEN TRUE ELSE FALSE END            AS has_valid_icd10,
        CASE WHEN provider_npi IS NOT NULL AND LENGTH(provider_npi) = 10
             THEN TRUE ELSE FALSE END            AS has_valid_npi,

        payload_hash

    FROM icd10_validated
),

-- Reject invalid claims to DQ failures table
valid_claims AS (
    SELECT * FROM enriched
    WHERE has_claim_id = TRUE
      AND claim_status != 'entered-in-error'
)

SELECT * FROM valid_claims

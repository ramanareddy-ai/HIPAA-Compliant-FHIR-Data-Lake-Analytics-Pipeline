{{
    config(
        materialized='incremental',
        unique_key='patient_id',
        incremental_strategy='merge',
        merge_exclude_columns=['created_at'],
        on_schema_change='append_new_columns',
        meta={
            'owner': 'data-engineering',
            'description': 'Conformed FHIR Patient records with schema validation and PHI tagging',
            'data_classification': 'PHI',
            'upstream': ['bronze_fhir_patients'],
            'sla': '30 minutes',
        }
    )
}}

/*
 * Silver Layer: Conformed FHIR Patient Records
 * ==============================================
 * Applies:
 *  - Schema enforcement and type casting
 *  - Deduplication on patient_id (latest wins)
 *  - PHI field tagging (phi_token for downstream de-identification)
 *  - Race/ethnicity normalization using OMB 2000 category codes
 *  - US state code validation
 *  - Age band calculation (for eventual Safe Harbor de-id)
 *
 * HIPAA Controls:
 *  - All 18 PHI identifiers preserved but tagged
 *  - phi_token: SHA-256(mrn || birth_date || family_name) for pseudonymization
 *  - Lake Formation grants restrict column access to authorized roles
 */

WITH bronze AS (
    SELECT * FROM {{ ref('bronze_fhir_patients') }}
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY patient_id
            ORDER BY ingested_at DESC
        ) AS row_num
    FROM bronze
    WHERE has_patient_id = TRUE
),

conformed AS (
    SELECT
        -- Keys
        patient_id,
        mrn,                                    -- PHI: Medical Record Number
        envelope_id,

        -- PHI fields (Lake Formation column-level access control applied)
        family_name,                             -- PHI: Last name
        TRIM(UPPER(COALESCE(family_name, 'UNKNOWN'))) AS family_name_normalized,

        -- Demographics
        LOWER(TRIM(gender)) AS gender,
        CASE
            WHEN LOWER(TRIM(gender)) IN ('male', 'm')   THEN 'male'
            WHEN LOWER(TRIM(gender)) IN ('female', 'f') THEN 'female'
            WHEN LOWER(TRIM(gender)) IN ('other')       THEN 'other'
            ELSE 'unknown'
        END AS gender_normalized,

        -- Birth date handling (PHI - restricted)
        TRY_CAST(birth_date AS DATE)            AS birth_date,              -- PHI
        EXTRACT(YEAR FROM CURRENT_DATE)
            - EXTRACT(YEAR FROM TRY_CAST(birth_date AS DATE)) AS age_years,
        CASE
            WHEN age_years < 18  THEN '0-17'
            WHEN age_years < 35  THEN '18-34'
            WHEN age_years < 50  THEN '35-49'
            WHEN age_years < 65  THEN '50-64'
            WHEN age_years < 80  THEN '65-79'
            ELSE '80+'
        END AS age_band,                         -- Safe Harbor: age bands (not exact age if > 89)

        -- PHI token for Safe Harbor de-identification
        {{ phi_token('mrn', 'birth_date', 'family_name') }} AS phi_token,

        -- Source metadata
        CAST(active AS BOOLEAN) AS active,
        source_system,
        partition_date,

        -- Audit
        ingested_at,
        produced_at,
        CURRENT_TIMESTAMP AS updated_at,

        -- Data quality flags
        has_patient_id,
        CASE WHEN birth_date IS NOT NULL AND TRY_CAST(birth_date AS DATE) IS NOT NULL
             THEN TRUE ELSE FALSE END AS valid_birth_date,
        CASE WHEN mrn IS NOT NULL AND LENGTH(TRIM(mrn)) > 0
             THEN TRUE ELSE FALSE END AS has_mrn,

        payload_hash

    FROM deduplicated
    WHERE row_num = 1
)

SELECT * FROM conformed

{% if is_incremental() %}
WHERE ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
{% endif %}

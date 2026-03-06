/*
 * Data Quality Test: Valid LOINC Codes in Silver Observations
 * ============================================================
 * LOINC codes format: 1-5 digits + hyphen + 1 check digit
 * Example: 4548-4 (HbA1c), 2160-0 (Creatinine), 718-7 (Hemoglobin)
 *
 * Validates against known LOINC codes used in the pipeline.
 * Full LOINC validation would require loading the LOINC database as a seed.
 */

WITH known_loinc AS (
    SELECT loinc_code FROM {{ ref('seed_loinc_reference') }}
),

invalid_loinc AS (
    SELECT
        observation_id,
        patient_id,
        loinc_code,
        loinc_display,
        'INVALID_LOINC_FORMAT' AS violation_type
    FROM {{ ref('silver_fhir_observations') }}
    WHERE
        -- LOINC format: digits-digit
        NOT loinc_code ~ '^\d{1,5}-\d$'
        AND loinc_code IS NOT NULL
),

unknown_loinc AS (
    SELECT
        o.observation_id,
        o.patient_id,
        o.loinc_code,
        o.loinc_display,
        'UNRECOGNIZED_LOINC_CODE' AS violation_type
    FROM {{ ref('silver_fhir_observations') }} o
    LEFT JOIN known_loinc k ON k.loinc_code = o.loinc_code
    WHERE k.loinc_code IS NULL
      AND o.loinc_code IS NOT NULL
      AND o.loinc_code ~ '^\d{1,5}-\d$'   -- valid format but not in reference
)

SELECT * FROM invalid_loinc
UNION ALL
SELECT * FROM unknown_loinc
LIMIT 100

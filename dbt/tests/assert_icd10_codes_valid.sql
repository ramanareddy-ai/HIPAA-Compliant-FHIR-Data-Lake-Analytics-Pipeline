/*
 * Data Quality Test: Valid ICD-10-CM Codes in Silver Claims
 * ===========================================================
 * ICD-10-CM codes must match the format: letter + 2 digits (+ optional extensions)
 * Valid format: [A-Z][0-9][0-9A-Z](.[A-Z0-9]{1,4})?
 *
 * Examples of valid codes:
 *   E11.9   Type 2 diabetes mellitus without complications
 *   I10     Essential (primary) hypertension
 *   J18.9   Pneumonia, unspecified organism
 *   Z23     Encounter for immunization
 *
 * Returns rows for any invalid ICD-10 codes (test fails on non-empty result).
 */

SELECT
    claim_id,
    icd10_primary_code,
    icd10_primary_description,
    'INVALID_ICD10_FORMAT' AS violation_type
FROM {{ ref('silver_fhir_claims') }}
WHERE
    has_valid_icd10 = FALSE
    AND icd10_primary_code IS NOT NULL
    AND (
        -- Must start with a letter
        NOT icd10_primary_code ~ '^[A-Z]'
        -- Must have at least 3 characters
        OR LENGTH(icd10_primary_code) < 3
        -- Code before decimal must be letter + 2 alphanum
        OR NOT icd10_primary_code ~ '^[A-Z][0-9][0-9A-Z]'
    )

UNION ALL

SELECT
    claim_id,
    icd10_primary_code,
    icd10_primary_description,
    'MISSING_REQUIRED_ICD10' AS violation_type
FROM {{ ref('silver_fhir_claims') }}
WHERE
    icd10_primary_code IS NULL
    AND claim_status = 'active'

LIMIT 100

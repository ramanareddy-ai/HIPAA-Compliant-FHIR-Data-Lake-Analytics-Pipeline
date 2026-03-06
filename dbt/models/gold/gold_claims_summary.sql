{{
    config(
        materialized='table',
        meta={
            'owner': 'analytics',
            'description': 'Aggregate claims analytics by ICD-10 chapter, provider, and time period',
            'data_classification': 'Deidentified',
            'pii': false,
        }
    )
}}

/*
 * Gold Layer: Claims Analytics Summary
 * ======================================
 * Aggregated claims metrics for population health analytics.
 * All aggregations ensure cohort size ≥ {{ var('min_cell_count') }} for small cell suppression.
 *
 * Dimensions:
 *   - ICD-10 Chapter (clinical category)
 *   - Service year/quarter
 *   - Claim type (professional, institutional, pharmacy)
 *
 * Metrics:
 *   - Claim volume and charge amounts
 *   - Unique patient counts (suppressed if < 11)
 *   - Diagnosis code frequency
 *   - Provider NPI (not PHI - public registry)
 */

WITH claims AS (
    SELECT * FROM {{ ref('silver_fhir_claims') }}
    WHERE claim_status = 'active'
      AND has_valid_icd10 = TRUE
),

aggregated AS (
    SELECT
        -- Dimensions (no PHI)
        service_year,
        service_quarter,
        service_month,
        icd10_chapter,
        LEFT(icd10_primary_code, 3)             AS icd10_category,  -- 3-char category, not full code
        icd10_primary_code,
        icd10_primary_description,
        claim_status,
        source_system,

        -- Volume metrics
        COUNT(DISTINCT claim_id)                AS claim_count,
        COUNT(DISTINCT patient_id)              AS unique_patients,     -- phi_token in prod
        COUNT(DISTINCT provider_npi)            AS unique_providers,

        -- Financial metrics
        SUM(total_charge_amount_clean)          AS total_charges,
        AVG(total_charge_amount_clean)          AS avg_charge,
        PERCENTILE_CONT(0.5) WITHIN GROUP
            (ORDER BY total_charge_amount_clean) AS median_charge,
        PERCENTILE_CONT(0.9) WITHIN GROUP
            (ORDER BY total_charge_amount_clean) AS p90_charge,

        -- Data quality
        AVG(CASE WHEN has_valid_npi THEN 1.0 ELSE 0.0 END) AS npi_completeness_rate,
        AVG(CASE WHEN has_valid_icd10 THEN 1.0 ELSE 0.0 END) AS icd10_completeness_rate,

        CURRENT_TIMESTAMP AS updated_at

    FROM claims
    GROUP BY 1,2,3,4,5,6,7,8,9
)

-- Apply small cell suppression
SELECT *
FROM aggregated
WHERE unique_patients >= {{ var('min_cell_count', 11) }}
ORDER BY service_year DESC, service_quarter DESC, claim_count DESC

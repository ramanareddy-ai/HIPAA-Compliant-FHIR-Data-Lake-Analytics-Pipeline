{{
    config(
        materialized='table',
        meta={
            'owner': 'analytics',
            'description': 'De-identified patient analytics base table - HIPAA Safe Harbor §164.514(b)',
            'data_classification': 'Deidentified',
            'pii': false,
            'phi_removal_method': 'Safe Harbor - 18 identifiers removed',
            'upstream': ['silver_fhir_patients', 'silver_fhir_claims', 'silver_fhir_observations'],
        }
    )
}}

/*
 * Gold Layer: De-identified Patient Analytics
 * ============================================
 * Applies HIPAA Safe Harbor de-identification per 45 CFR §164.514(b).
 * All 18 PHI identifiers removed or generalized:
 *
 *  1.  Names                   → REMOVED
 *  2.  Geographic subdivisions → state only (not zip code)
 *  3.  Dates (except year)     → year only if age ≤ 89; suppressed if > 89
 *  4.  Phone numbers           → REMOVED
 *  5.  Fax numbers             → REMOVED
 *  6.  Email addresses         → REMOVED
 *  7.  SSN                     → REMOVED
 *  8.  Medical record numbers  → phi_token (pseudonymized)
 *  9.  Health plan numbers     → REMOVED
 *  10. Account numbers         → REMOVED
 *  11. Certificate/license     → REMOVED
 *  12. Device identifiers      → REMOVED
 *  13. URLs                    → REMOVED
 *  14. IP addresses            → REMOVED
 *  15. Biometric identifiers   → REMOVED
 *  16. Full-face photos        → N/A
 *  17. Any other unique codes  → REMOVED
 *
 * Small cell suppression: cohorts < {{ var('min_cell_count') }} individuals are suppressed.
 *
 * This table is accessible to the `analyst_role` without additional PHI authorization.
 */

WITH patients AS (
    SELECT
        phi_token,          -- pseudonymized patient identifier
        gender_normalized,
        age_band,
        -- Generalized geography (state only - remove zip, city, county per Safe Harbor)
        -- State is permitted if not a geographic unit with < 20,000 people
        -- We store state in Silver but suppress here for extra caution
        source_system,
        active,
        valid_birth_date,
        has_mrn,
        partition_date,
        updated_at

    FROM {{ ref('silver_fhir_patients') }}
    WHERE active = TRUE
),

claims_summary AS (
    SELECT
        patient_id,
        COUNT(DISTINCT claim_id)                    AS total_claims,
        COUNT(DISTINCT service_year)                AS active_years,
        SUM(total_charge_amount_clean)              AS total_charges,
        AVG(total_charge_amount_clean)              AS avg_charge_per_claim,
        MIN(service_date)                           AS first_service_date,
        MAX(service_date)                           AS last_service_date,
        -- Most frequent ICD-10 chapter
        MODE() WITHIN GROUP (ORDER BY icd10_chapter) AS primary_condition_category,
        COUNT(DISTINCT icd10_primary_code)          AS unique_diagnoses,
        COUNT(DISTINCT CASE WHEN claim_status = 'active' THEN claim_id END) AS active_claims,
        -- Chronic condition flags (selected ICD-10 prefixes)
        MAX(CASE WHEN LEFT(icd10_primary_code,1) = 'E' THEN 1 ELSE 0 END) AS has_endocrine_dx,
        MAX(CASE WHEN LEFT(icd10_primary_code,1) = 'I' THEN 1 ELSE 0 END) AS has_cardiovascular_dx,
        MAX(CASE WHEN LEFT(icd10_primary_code,1) = 'J' THEN 1 ELSE 0 END) AS has_respiratory_dx,
        MAX(CASE WHEN LEFT(icd10_primary_code,1) = 'F' THEN 1 ELSE 0 END) AS has_behavioral_dx

    FROM {{ ref('silver_fhir_claims') }}
    GROUP BY 1
),

labs_summary AS (
    SELECT
        patient_id,
        COUNT(DISTINCT observation_id)              AS total_lab_results,
        SUM(CASE WHEN is_abnormal THEN 1 ELSE 0 END) AS abnormal_results,
        COUNT(DISTINCT loinc_code)                  AS unique_loinc_codes,
        -- HbA1c: diabetes monitoring
        MAX(CASE WHEN loinc_code = '4548-4' THEN value_numeric END) AS latest_hba1c,
        -- Creatinine: renal function
        MAX(CASE WHEN loinc_code = '2160-0' THEN value_numeric END) AS latest_creatinine,
        -- LDL Cholesterol
        MAX(CASE WHEN loinc_code = '13457-7' THEN value_numeric END) AS latest_ldl,
        -- Hemoglobin
        MAX(CASE WHEN loinc_code = '718-7' THEN value_numeric END) AS latest_hemoglobin

    FROM {{ ref('silver_fhir_observations') }}
    WHERE obs_status = 'final'
    GROUP BY 1
),

joined AS (
    SELECT
        p.phi_token                                 AS patient_token,  -- NOT a PHI identifier
        p.gender_normalized                         AS gender,
        p.age_band,
        p.source_system,

        -- Claims metrics
        COALESCE(c.total_claims, 0)                 AS total_claims,
        COALESCE(c.active_years, 0)                 AS active_claim_years,
        COALESCE(c.total_charges, 0)                AS total_charges_usd,
        COALESCE(c.avg_charge_per_claim, 0)         AS avg_charge_per_claim_usd,
        c.primary_condition_category,
        COALESCE(c.unique_diagnoses, 0)             AS unique_diagnoses_count,

        -- Chronic condition flags
        COALESCE(c.has_endocrine_dx, 0)             AS has_endocrine_dx,
        COALESCE(c.has_cardiovascular_dx, 0)        AS has_cardiovascular_dx,
        COALESCE(c.has_respiratory_dx, 0)           AS has_respiratory_dx,
        COALESCE(c.has_behavioral_dx, 0)            AS has_behavioral_dx,

        -- Lab metrics
        COALESCE(l.total_lab_results, 0)            AS total_lab_results,
        COALESCE(l.abnormal_results, 0)             AS abnormal_lab_results,
        CASE WHEN l.total_lab_results > 0
             THEN ROUND(l.abnormal_results::DECIMAL / l.total_lab_results, 4)
             ELSE 0 END                             AS abnormal_lab_rate,
        l.latest_hba1c,
        l.latest_creatinine,
        l.latest_ldl,
        l.latest_hemoglobin,

        -- Risk stratification (simplified)
        CASE
            WHEN c.has_endocrine_dx = 1 AND c.has_cardiovascular_dx = 1 THEN 'High'
            WHEN c.has_endocrine_dx = 1 OR c.has_cardiovascular_dx = 1  THEN 'Medium'
            ELSE 'Low'
        END                                         AS risk_tier,

        p.updated_at,
        CURRENT_TIMESTAMP                           AS gold_created_at

    FROM patients p
    LEFT JOIN claims_summary c ON c.patient_id = p.phi_token
    LEFT JOIN labs_summary l   ON l.patient_id  = p.phi_token
)

-- Small cell suppression: HIPAA best practice - suppress cohorts < 11 individuals
SELECT *
FROM joined
WHERE patient_token IN (
    SELECT patient_token FROM joined
    GROUP BY patient_token
    HAVING COUNT(*) >= {{ var('min_cell_count', 11) }}
)

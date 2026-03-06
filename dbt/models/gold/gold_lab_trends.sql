{{
    config(
        materialized='table',
        meta={
            'owner': 'analytics',
            'description': 'Population-level lab result trends by LOINC code and demographic segment',
            'data_classification': 'Deidentified',
            'pii': false,
            'coding_systems': ['LOINC'],
        }
    )
}}

/*
 * Gold Layer: Lab Result Population Trends
 * ==========================================
 * Aggregated LOINC-coded lab trends for population health analytics.
 *
 * Key LOINC panels analyzed:
 *   4548-4  HbA1c (diabetes management)
 *   2160-0  Creatinine (CKD staging)
 *   13457-7 LDL-C (cardiovascular risk)
 *   718-7   Hemoglobin (anemia screening)
 *   6690-2  WBC (infection/inflammatory marker)
 *   55284-4 Blood pressure panel
 *
 * SNOMED CT body site codes referenced in upstream Silver layer.
 * Small cell suppression: cohorts < 11 suppressed per HIPAA best practice.
 */

WITH obs AS (
    SELECT * FROM {{ ref('silver_fhir_observations') }}
    WHERE obs_status = 'final'
      AND has_loinc_code = TRUE
      AND has_result = TRUE
),

patients AS (
    SELECT phi_token, gender_normalized, age_band
    FROM {{ ref('silver_fhir_patients') }}
),

joined AS (
    SELECT
        o.loinc_code,
        o.loinc_display,
        o.lab_category,
        o.interpretation_display,
        o.is_abnormal,
        o.value_unit,
        p.gender_normalized  AS gender,
        p.age_band,
        DATE_TRUNC('month', o.effective_datetime) AS observation_month,
        o.value_numeric

    FROM obs o
    LEFT JOIN patients p ON p.phi_token = o.patient_id
    WHERE o.value_numeric IS NOT NULL
),

monthly_stats AS (
    SELECT
        loinc_code,
        loinc_display,
        lab_category,
        value_unit,
        gender,
        age_band,
        observation_month,

        -- Volume
        COUNT(*)                                        AS result_count,
        COUNT(DISTINCT patient_id)                      AS unique_patients,
        SUM(CASE WHEN is_abnormal THEN 1 ELSE 0 END)   AS abnormal_count,

        -- Statistical moments
        AVG(value_numeric)                              AS mean_value,
        STDDEV(value_numeric)                           AS stddev_value,
        PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY value_numeric) AS p25_value,
        PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY value_numeric) AS median_value,
        PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY value_numeric) AS p75_value,
        PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY value_numeric) AS p95_value,
        MIN(value_numeric)                              AS min_value,
        MAX(value_numeric)                              AS max_value,

        CURRENT_TIMESTAMP AS updated_at

    FROM joined
    GROUP BY 1,2,3,4,5,6,7
)

-- Small cell suppression
SELECT *
FROM monthly_stats
WHERE unique_patients >= {{ var('min_cell_count', 11) }}
ORDER BY observation_month DESC, loinc_code, lab_category

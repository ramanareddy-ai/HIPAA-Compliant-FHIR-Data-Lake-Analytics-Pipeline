{{
    config(
        materialized='incremental',
        unique_key='observation_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns',
        meta={
            'owner': 'data-engineering',
            'description': 'Conformed lab results with LOINC coding and reference range validation',
            'data_classification': 'PHI',
            'coding_systems': ['LOINC', 'SNOMED CT'],
        }
    )
}}

/*
 * Silver Layer: Conformed FHIR Observations (Lab Results)
 * ========================================================
 * LOINC (Logical Observation Identifiers Names and Codes):
 *   Universal standard for lab tests and clinical observations.
 *   Used by all major lab systems (Quest, LabCorp, hospital LIS).
 *
 * SNOMED CT (Systematized Nomenclature of Medicine):
 *   Clinical terminology for observations, findings, body structures.
 *   Used for observation methods and body sites.
 *
 * Key LOINC panels represented:
 *   2160-0  Creatinine [Mass/volume] in Serum
 *   4548-4  Hemoglobin A1c/Hemoglobin.total in Blood
 *   2345-7  Glucose [Mass/volume] in Serum
 *   718-7   Hemoglobin [Mass/volume] in Blood
 *   6690-2  Leukocytes [#/volume] in Blood by Automated count
 *   55284-4 Blood pressure panel
 */

WITH source AS (
    SELECT
        envelope_id,
        JSON_EXTRACT_PATH_TEXT(payload_json, 'id')                      AS observation_id,
        SPLIT_PART(
            JSON_EXTRACT_PATH_TEXT(
                JSON_EXTRACT_PATH_TEXT(payload_json, 'subject'), 'reference'
            ), '/', 2
        )                                                                AS patient_id,
        SPLIT_PART(
            JSON_EXTRACT_PATH_TEXT(
                JSON_EXTRACT_PATH_TEXT(payload_json, 'encounter'), 'reference'
            ), '/', 2
        )                                                                AS encounter_id,

        -- LOINC code
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_PATH_TEXT(
                JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
                    JSON_EXTRACT_PATH_TEXT(payload_json, 'code', 'coding'), 0
                ), 'code'
            ), ''
        )                                                                AS loinc_code_raw,

        JSON_EXTRACT_PATH_TEXT(payload_json, 'code', 'text')            AS loinc_display,
        JSON_EXTRACT_PATH_TEXT(payload_json, 'status')                  AS obs_status,
        JSON_EXTRACT_PATH_TEXT(payload_json, 'effectiveDateTime')       AS effective_datetime_raw,

        -- Numeric value
        JSON_EXTRACT_PATH_TEXT(payload_json, 'valueQuantity', 'value')  AS value_raw,
        JSON_EXTRACT_PATH_TEXT(payload_json, 'valueQuantity', 'unit')   AS value_unit,
        JSON_EXTRACT_PATH_TEXT(payload_json, 'valueString')             AS value_string,

        -- Interpretation
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
                JSON_EXTRACT_PATH_TEXT(payload_json, 'interpretation'), 0
            ), 'coding', '0', 'code'
        )                                                                AS interpretation_code,

        -- Reference range
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
                JSON_EXTRACT_PATH_TEXT(payload_json, 'referenceRange'), 0
            ), 'low', 'value'
        )                                                                AS ref_range_low_raw,
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
                JSON_EXTRACT_PATH_TEXT(payload_json, 'referenceRange'), 0
            ), 'high', 'value'
        )                                                                AS ref_range_high_raw,

        source_system,
        ingested_at,
        produced_at,
        partition_date

    FROM {{ source('bronze_glue', 'fhir_observation') }}
    WHERE resource_type = 'Observation'
    {% if is_incremental() %}
        AND ingested_at > (SELECT MAX(ingested_at) FROM {{ this }})
    {% endif %}
),

typed AS (
    SELECT
        observation_id,
        patient_id,
        encounter_id,

        -- LOINC classification
        TRIM(loinc_code_raw)                        AS loinc_code,
        loinc_display,
        -- Map common LOINC codes to clinical categories
        CASE
            WHEN loinc_code_raw IN ('2160-0','38483-4','59826-8') THEN 'Renal Function'
            WHEN loinc_code_raw IN ('4548-4','17856-6')           THEN 'Diabetes Monitoring'
            WHEN loinc_code_raw IN ('2345-7','41604-0')           THEN 'Blood Glucose'
            WHEN loinc_code_raw IN ('718-7','59260-0','6690-2',
                                     '777-3','32623-1')            THEN 'Complete Blood Count'
            WHEN loinc_code_raw IN ('2093-3','2085-9','13457-7',
                                     '2571-8')                     THEN 'Lipid Panel'
            WHEN loinc_code_raw IN ('55284-4','8480-6','8462-4')  THEN 'Vital Signs'
            WHEN loinc_code_raw IN ('10839-9','48003-3')          THEN 'Troponin'
            WHEN loinc_code_raw IN ('6768-6','1742-6','1743-4')   THEN 'Liver Function'
            ELSE 'Other'
        END                                         AS lab_category,

        obs_status,
        TRY_CAST(effective_datetime_raw AS TIMESTAMP) AS effective_datetime,
        TRY_CAST(value_raw AS DECIMAL(18,4))        AS value_numeric,
        value_unit,
        value_string,
        interpretation_code,
        CASE
            WHEN interpretation_code IN ('H','HH','HU') THEN 'High'
            WHEN interpretation_code IN ('L','LL','LU') THEN 'Low'
            WHEN interpretation_code = 'N'              THEN 'Normal'
            WHEN interpretation_code = 'A'              THEN 'Abnormal'
            ELSE 'Unknown'
        END                                         AS interpretation_display,
        CASE WHEN interpretation_code NOT IN ('N', 'ND') AND interpretation_code IS NOT NULL
             THEN TRUE ELSE FALSE END               AS is_abnormal,

        TRY_CAST(ref_range_low_raw AS DECIMAL(18,4))  AS ref_range_low,
        TRY_CAST(ref_range_high_raw AS DECIMAL(18,4)) AS ref_range_high,

        source_system,
        ingested_at,
        produced_at,
        partition_date,
        CURRENT_TIMESTAMP AS updated_at,

        -- Data quality
        CASE WHEN observation_id IS NOT NULL THEN TRUE ELSE FALSE END AS has_obs_id,
        CASE WHEN loinc_code_raw IS NOT NULL THEN TRUE ELSE FALSE END AS has_loinc_code,
        CASE WHEN value_raw IS NOT NULL OR value_string IS NOT NULL THEN TRUE ELSE FALSE END AS has_result

    FROM source
    WHERE observation_id IS NOT NULL
)

SELECT * FROM typed
WHERE has_obs_id AND has_loinc_code

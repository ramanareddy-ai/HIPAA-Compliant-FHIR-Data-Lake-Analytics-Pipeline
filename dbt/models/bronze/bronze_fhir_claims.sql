{{
    config(
        materialized='view',
        meta={
            'owner': 'data-engineering',
            'description': 'Raw FHIR Claim resources with ICD-10-CM diagnosis codes',
            'data_classification': 'PHI',
            'fhir_resource': 'Claim',
            'coding_systems': ['ICD-10-CM', 'CPT', 'HCPCS'],
        }
    )
}}

/*
 * Bronze Layer: Raw FHIR Claims
 * ===============================
 * EDI 837 → FHIR R4 Claim resources from clearinghouse integration.
 * Contains ICD-10-CM diagnosis codes, CPT procedure codes, and PHI.
 *
 * Upstream: Claims clearinghouse → Kafka → S3 Bronze
 * Coding: ICD-10-CM (hl7.org/fhir/sid/icd-10-cm)
 *         CPT-4 (www.ama-assn.org/go/cpt)
 *         HCPCS Level II (cms.gov)
 */

SELECT
    envelope_id,
    produced_at,
    ingested_at,
    source_system,
    kafka_topic,
    partition_date,
    partition_hour,
    payload_json,

    -- Core claim fields
    JSON_EXTRACT_PATH_TEXT(payload_json, 'id')                              AS claim_id,
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_PATH_TEXT(payload_json, 'patient'), 'reference'
    )                                                                        AS patient_ref,
    -- Extract patient_id from "Patient/uuid" reference
    SPLIT_PART(
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_PATH_TEXT(payload_json, 'patient'), 'reference'
        ), '/', 2
    )                                                                        AS patient_id,

    JSON_EXTRACT_PATH_TEXT(payload_json, 'status')                          AS claim_status,
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_PATH_TEXT(payload_json, 'type'),
        'coding'
    )                                                                        AS claim_type_coding,
    JSON_EXTRACT_PATH_TEXT(payload_json, 'created')                         AS created_at,

    -- Billing period
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_PATH_TEXT(payload_json, 'billablePeriod'), 'start'
    )                                                                        AS service_date_start,
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_PATH_TEXT(payload_json, 'billablePeriod'), 'end'
    )                                                                        AS service_date_end,

    -- Provider NPI
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_PATH_TEXT(
            JSON_EXTRACT_PATH_TEXT(payload_json, 'provider'), 'identifier'
        ), 'value'
    )                                                                        AS provider_npi,

    -- Total charge
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_PATH_TEXT(payload_json, 'total'), 'value'
    )::DECIMAL(12,2)                                                         AS total_charge_amount,

    -- Raw diagnosis/procedure JSON for Silver layer parsing
    JSON_EXTRACT_PATH_TEXT(payload_json, 'diagnosis')                       AS diagnoses_json,
    JSON_EXTRACT_PATH_TEXT(payload_json, 'procedure')                       AS procedures_json,
    JSON_EXTRACT_PATH_TEXT(payload_json, 'item')                            AS items_json,

    -- Quality flags
    CASE WHEN JSON_EXTRACT_PATH_TEXT(payload_json, 'id') IS NOT NULL THEN TRUE ELSE FALSE END AS has_claim_id,
    MD5(payload_json) AS payload_hash

FROM {{ source('bronze_glue', 'fhir_claim') }}
WHERE
    resource_type = 'Claim'
    AND JSON_EXTRACT_PATH_TEXT(payload_json, 'id') IS NOT NULL
    {% if is_incremental() %}
        AND partition_date >= '{{ var("start_date", modules.datetime.date.today().isoformat()) }}'
    {% endif %}

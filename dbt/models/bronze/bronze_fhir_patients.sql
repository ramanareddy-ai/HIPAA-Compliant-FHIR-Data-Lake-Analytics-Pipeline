{{
    config(
        materialized='view',
        meta={
            'owner': 'data-engineering',
            'description': 'Raw FHIR Patient resources from S3 Bronze layer',
            'data_classification': 'PHI',
            'pii_fields': ['given_name', 'family_name', 'birth_date', 'ssn', 'address', 'phone', 'email', 'mrn', 'insurance_id'],
            'source_system': 'ehr',
            'fhir_resource': 'Patient',
            'fhir_version': 'R4',
        }
    )
}}

/*
 * Bronze Layer: Raw FHIR Patient Resources
 * ==========================================
 * Direct view over S3 Iceberg tables crawled by AWS Glue.
 * No transformations applied - preserves raw ingested state.
 * PHI is present and encrypted at rest via KMS.
 *
 * Upstream: Kafka → S3 Sink Consumer → S3 Bronze Bucket
 * Downstream: silver_fhir_patients (Silver layer)
 *
 * HIPAA Note: Access restricted to data-engineers role via Lake Formation.
 */

SELECT
    -- Kafka envelope metadata
    envelope_id,
    produced_at,
    ingested_at,
    source_system,
    kafka_topic,
    kafka_partition,
    kafka_offset,
    resource_type,
    schema_version,
    partition_date,
    partition_hour,

    -- Parse FHIR JSON payload
    payload_json,

    -- Extracted PHI fields (tagged for Lake Formation column-level security)
    JSON_EXTRACT_PATH_TEXT(payload_json, 'id')                              AS patient_id,
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
            JSON_EXTRACT_PATH_TEXT(payload_json, 'name'), 0
        ), 'family'
    )                                                                        AS family_name,        -- PHI
    JSON_EXTRACT_PATH_TEXT(payload_json, 'gender')                          AS gender,
    JSON_EXTRACT_PATH_TEXT(payload_json, 'birthDate')                       AS birth_date,          -- PHI
    JSON_EXTRACT_PATH_TEXT(payload_json, 'active')                          AS active,

    -- Source MRN from identifiers array
    JSON_EXTRACT_PATH_TEXT(
        JSON_EXTRACT_ARRAY_ELEMENT_TEXT(
            JSON_EXTRACT_PATH_TEXT(payload_json, 'identifier'), 0
        ), 'value'
    )                                                                        AS mrn,                -- PHI

    -- Ingestion quality flags
    CASE WHEN payload_json IS NULL OR payload_json = '{}' THEN FALSE ELSE TRUE END AS has_payload,
    CASE WHEN JSON_EXTRACT_PATH_TEXT(payload_json, 'id') IS NOT NULL THEN TRUE ELSE FALSE END AS has_patient_id,

    -- Record hash for deduplication in Silver
    MD5(payload_json)                                                        AS payload_hash

FROM {{ source('bronze_glue', 'fhir_patient') }}
WHERE
    resource_type = 'Patient'
    AND has_payload = TRUE
    {% if is_incremental() %}
        AND partition_date >= '{{ var("start_date", modules.datetime.date.today().isoformat()) }}'
    {% endif %}

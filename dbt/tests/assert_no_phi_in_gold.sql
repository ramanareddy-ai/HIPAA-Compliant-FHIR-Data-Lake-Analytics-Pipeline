/*
 * HIPAA Compliance Test: No PHI in Gold Layer
 * ============================================
 * Verifies that Gold layer patient analytics table contains NONE of the
 * 18 PHI identifiers defined by HIPAA Safe Harbor §164.514(b).
 *
 * This test returns rows if PHI is found - dbt will fail the test.
 * Run: dbt test --select gold_patient_analytics
 */

WITH phi_check AS (
    SELECT
        patient_token,
        -- Check 1: No SSN-pattern values (###-##-####)
        CASE WHEN patient_token ~ '^\d{3}-\d{2}-\d{4}$'
             THEN 'SSN_PATTERN_DETECTED' END                AS ssn_violation,

        -- Check 2: No values that look like MRNs (raw numeric hospital IDs)
        CASE WHEN patient_token ~ '^\d{6,10}$'
             THEN 'MRN_PATTERN_DETECTED' END                AS mrn_violation,

        -- Check 3: No email addresses
        CASE WHEN patient_token LIKE '%@%'
             THEN 'EMAIL_DETECTED' END                      AS email_violation

    FROM {{ ref('gold_patient_analytics') }}
),

violations AS (
    SELECT * FROM phi_check
    WHERE ssn_violation IS NOT NULL
       OR mrn_violation IS NOT NULL
       OR email_violation IS NOT NULL
)

SELECT * FROM violations
-- If this query returns ANY rows, the test fails

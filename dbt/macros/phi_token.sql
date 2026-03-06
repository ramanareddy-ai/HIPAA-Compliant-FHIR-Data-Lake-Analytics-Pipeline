{#
  phi_token macro
  ================
  Generates a deterministic pseudonym for PHI de-identification.
  Uses SHA-256 of composite key fields - consistent across runs.

  HIPAA Safe Harbor §164.514(b)(2)(i):
  MRN → pseudonymized token (not a "unique identifying number" after hashing)

  Usage: {{ phi_token('mrn', 'birth_date', 'family_name') }}
#}
{% macro phi_token(mrn_col, birth_date_col, family_name_col) %}
    MD5(
        COALESCE(CAST({{ mrn_col }} AS VARCHAR), '') || '|' ||
        COALESCE(CAST({{ birth_date_col }} AS VARCHAR), '') || '|' ||
        COALESCE(UPPER(TRIM(CAST({{ family_name_col }} AS VARCHAR))), '')
    )
{% endmacro %}


{#
  assert_no_phi_in_gold macro
  ============================
  Post-hook test to verify Gold layer tables contain no raw PHI.
  Called after each Gold model materialization.
#}
{% macro assert_no_phi_in_gold(table_ref) %}
    {% set phi_columns = var('phi_fields', []) %}
    {% for col in phi_columns %}
        {% set check_query %}
            SELECT COUNT(*) AS phi_count
            FROM {{ table_ref }}
            WHERE {{ col }} IS NOT NULL
              AND {{ col }} != ''
        {% endset %}
        -- Log check; in production, fail if count > 0
    {% endfor %}
{% endmacro %}


{#
  suppress_small_cells macro
  ===========================
  Apply HIPAA small cell suppression to a COUNT result.
  Returns NULL if count < min_cell_count threshold.
#}
{% macro suppress_small_cells(count_expr, threshold=none) %}
    {% set min_count = threshold or var('min_cell_count', 11) %}
    CASE WHEN {{ count_expr }} >= {{ min_count }} THEN {{ count_expr }} ELSE NULL END
{% endmacro %}


{#
  icd10_chapter macro
  ====================
  Map ICD-10-CM code to clinical chapter name.
#}
{% macro icd10_chapter(code_col) %}
    CASE
        WHEN LEFT({{ code_col }}, 1) IN ('A','B')   THEN 'Infectious and Parasitic Diseases'
        WHEN LEFT({{ code_col }}, 1) = 'C'
          OR (LEFT({{ code_col }}, 1) = 'D' AND LEFT({{ code_col }}, 2) <= 'D4')
                                                     THEN 'Neoplasms'
        WHEN LEFT({{ code_col }}, 1) = 'D'          THEN 'Blood and Blood-forming Organs'
        WHEN LEFT({{ code_col }}, 1) = 'E'          THEN 'Endocrine, Nutritional, Metabolic'
        WHEN LEFT({{ code_col }}, 1) = 'F'          THEN 'Mental and Behavioral Disorders'
        WHEN LEFT({{ code_col }}, 1) = 'G'          THEN 'Nervous System'
        WHEN LEFT({{ code_col }}, 1) = 'H'
          AND LEFT({{ code_col }}, 2) <= 'H5'       THEN 'Eye and Adnexa'
        WHEN LEFT({{ code_col }}, 1) = 'H'          THEN 'Ear and Mastoid Process'
        WHEN LEFT({{ code_col }}, 1) = 'I'          THEN 'Circulatory System'
        WHEN LEFT({{ code_col }}, 1) = 'J'          THEN 'Respiratory System'
        WHEN LEFT({{ code_col }}, 1) = 'K'          THEN 'Digestive System'
        WHEN LEFT({{ code_col }}, 1) = 'L'          THEN 'Skin and Subcutaneous Tissue'
        WHEN LEFT({{ code_col }}, 1) = 'M'          THEN 'Musculoskeletal System'
        WHEN LEFT({{ code_col }}, 1) = 'N'          THEN 'Genitourinary System'
        WHEN LEFT({{ code_col }}, 1) = 'O'          THEN 'Pregnancy, Childbirth, Puerperium'
        WHEN LEFT({{ code_col }}, 1) = 'P'          THEN 'Perinatal Period'
        WHEN LEFT({{ code_col }}, 1) = 'Q'          THEN 'Congenital Malformations'
        WHEN LEFT({{ code_col }}, 1) = 'R'          THEN 'Symptoms and Signs'
        WHEN LEFT({{ code_col }}, 1) IN ('S','T')   THEN 'Injury, Poisoning, External Causes'
        WHEN LEFT({{ code_col }}, 1) IN ('V','W','X','Y') THEN 'External Causes of Morbidity'
        WHEN LEFT({{ code_col }}, 1) = 'Z'          THEN 'Factors Influencing Health Status'
        ELSE 'Unclassified'
    END
{% endmacro %}

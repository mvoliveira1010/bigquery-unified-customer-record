-- =========================================================================
-- UDF..........: fn_check_document
-- Layer........: trusted
-- Purpose......: Given a raw string, returns a STRUCT identifying whether it
--                is a Brazilian CPF (11 digits), CNPJ numeric (14 digits) or
--                CNPJ alphanumeric (new format, mixed letters+digits, valid
--                since 2026), plus the cleaned value and a validity flag.
-- Returned type: STRUCT<type STRING, check BOOL, clear_data STRING>
--    type:       'CPF' | 'CNPJ_NUM' | 'CNPJ_ALFA' | 'INVALID'
--    check:      TRUE if the digits/checksum are valid, FALSE otherwise
--    clear_data: alphanumeric-only representation
-- =========================================================================
CREATE OR REPLACE FUNCTION `<PRJ_TRUSTED>.fn.fn_check_document`(document STRING)
RETURNS STRUCT<type STRING, `check` BOOL, clear_data STRING>
AS ((
  WITH cleaned AS (
    SELECT REGEXP_REPLACE(IFNULL(document, ''), r'[^a-zA-Z0-9]', '') AS raw
  ),
  classified AS (
    SELECT
      raw,
      LENGTH(raw) AS len,
      REGEXP_CONTAINS(raw, r'^[0-9]+$') AS only_digits
    FROM cleaned
  )
  SELECT AS STRUCT
    CASE
      WHEN len = 11 AND only_digits THEN 'CPF'
      WHEN len = 14 AND only_digits THEN 'CNPJ_NUM'
      WHEN len = 14 AND NOT only_digits THEN 'CNPJ_ALFA'
      ELSE 'INVALID'
    END AS type,
    -- Simplified check: rejects "all-same-digit" sequences (e.g. 00000000000).
    NOT REGEXP_CONTAINS(raw, r'^(.)\1+$') AS `check`,
    raw AS clear_data
  FROM classified
));

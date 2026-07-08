-- =========================================================================
-- UDF..........: fn_data_lineage
-- Purpose......: Appends a lineage record (source → target, procedure, DAG,
--                timestamp) to an incoming lineage string. The returned
--                value is meant to be stored in a `des_data_lineage` column
--                that flows through every temp table and ends up in the
--                final gold table for auditing / observability.
-- Return type..: STRING (JSON-encoded array of lineage nodes)
-- =========================================================================
CREATE OR REPLACE FUNCTION `<PRJ_TRUSTED>.fn.fn_data_lineage`(
  incoming_lineage  STRING,
  source_objects    STRING,   -- comma-separated
  target_object     STRING,
  procedure_name    STRING,
  dag_name          STRING,
  extra_1           STRING,
  extra_2           STRING
)
RETURNS STRING
AS ((
  SELECT
    CONCAT(
      IFNULL(incoming_lineage, ''),
      TO_JSON_STRING(STRUCT(
        source_objects  AS source_objects,
        target_object   AS target_object,
        procedure_name  AS procedure_name,
        dag_name        AS dag_name,
        CURRENT_TIMESTAMP() AS ts,
        extra_1         AS extra_1,
        extra_2         AS extra_2
      )),
      ','
    )
));

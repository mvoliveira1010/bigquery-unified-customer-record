-- =========================================================================
-- Procedure....: prc_log_exec
-- Purpose......: Persists an execution audit row (target, start ts, rows
--                affected, procedure, error message).
-- =========================================================================
CREATE OR REPLACE PROCEDURE `<PRJ_TRUSTED>.sp.prc_log_exec`(
  IN var_target      STRING,
  IN var_ts_start    TIMESTAMP,
  IN var_row_count   INT64,
  IN var_procedure   STRING,
  IN var_error_msg   STRING,
  IN var_prj_trusted STRING
)
BEGIN
  EXECUTE IMMEDIATE """
    INSERT INTO `""" || var_prj_trusted || """.control.tb_log_exec`
      (target_table, ts_start, ts_end, rows_affected, procedure_name, error_message)
    VALUES (@t, @ts, CURRENT_TIMESTAMP(), @rc, @proc, @err)
  """
  USING var_target    AS t,
        var_ts_start  AS ts,
        var_row_count AS rc,
        var_procedure AS proc,
        var_error_msg AS err;
END;

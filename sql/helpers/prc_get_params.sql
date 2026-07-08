-- =========================================================================
-- Procedure....: prc_get_params
-- Purpose......: Loads incremental-window and target-table configuration
--                from a control table for a given procedure name.
-- =========================================================================
CREATE OR REPLACE PROCEDURE `<PRJ_TRUSTED>.sp.prc_get_params`(
  IN  var_procedure   STRING,
  IN  var_prj_trusted STRING,
  OUT var_delta_ini   DATE,
  OUT var_delta_fim   DATE,
  OUT var_target      STRING
)
BEGIN
  EXECUTE IMMEDIATE """
    SELECT delta_ini, delta_fim, target_table
    FROM `""" || var_prj_trusted || """.control.tb_config_load`
    WHERE procedure_name = @p_proc
    LIMIT 1
  """
  INTO var_delta_ini, var_delta_fim, var_target
  USING var_procedure AS p_proc;
END;

CREATE OR REPLACE PROCEDURE `<PRJ_SENSITIVE_TRUSTED>.sp.prc_load_tb_unified_customer_record`(
  VAR_PRJ_RAW               STRING,
  VAR_PRJ_RAW_CUSTOM        STRING,
  VAR_PRJ_TRUSTED           STRING,
  VAR_PRJ_REFINED           STRING,
  VAR_PRJ_SENSITIVE_RAW     STRING,
  VAR_PRJ_SENSITIVE_TRUSTED STRING,
  VAR_PRJ_SENSITIVE_REFINED STRING
)
BEGIN
-- =========================================================================
-- Object.........: prc_load_tb_unified_customer_record
-- Layer..........: sensitive-trusted
-- Purpose........: Builds a Customer 360 "golden record" from 10+ source
--                  tables spread across marketplace, loyalty, ecommerce,
--                  resellers, partner billing and a public business
--                  registry.
-- Techniques.....: EXECUTE IMMEDIATE, QUALIFY ROW_NUMBER, ARRAY_AGG STRUCT
--                  LIMIT 1[OFFSET(0)].*, cascading COALESCE enrichment,
--                  MERGE upsert, NORMALIZE NFD, SAFE.DATE, structured
--                  EXCEPTION handling with @@row_count / @@error.message.
-- =========================================================================

DECLARE VAR_PROCEDURE         STRING    DEFAULT 'prc_load_tb_unified_customer_record';
DECLARE VAR_DAG               STRING    DEFAULT 'dag_load_unified_customer_record_daily';
DECLARE VAR_DELTA_INI         DATE;
DECLARE VAR_DELTA_FIM         DATE;
DECLARE VAR_TABLE             STRING;
DECLARE VAR_TS_START          TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE VAR_MAX_DT_HR_UPDATE  DATETIME;

BEGIN

    -- Load window + target table name from a control table.
    CALL sp.prc_get_params(VAR_PROCEDURE, VAR_PRJ_TRUSTED, VAR_DELTA_INI, VAR_DELTA_FIM, VAR_TABLE);

    -- =====================================================================
    -- 1) tmp_leads
    --    Cleans and deduplicates lead sign-ups.
    --    Highlights:
    --      - regex "all-same-digit" rejection for CPF/CNPJ
    --      - strip Brazilian country code 55 from phone numbers > 11 digits
    --      - STRING_AGG(DISTINCT ...) to consolidate phones/channels
    --      - QUALIFY ROW_NUMBER OVER with multi-criteria priority ordering
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_leads AS
      SELECT
        LOWER(a.email) AS email,
        a.name AS nome,
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(a.cpf, r'[^0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE REGEXP_REPLACE(a.cpf, r'[^0-9]', '')
        END AS cpf,
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(a.cnpj, r'[^a-zA-Z0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$|^[a-zA-Z]+$')
            THEN NULL
          ELSE REGEXP_REPLACE(a.cnpj, r'[^a-zA-Z0-9]', '')
        END AS cnpj,
        STRING_AGG(DISTINCT CONCAT('LEADS_', c.channel_desc), ', ') AS canais,
        a.birth_date AS dt_nascimento,
        b.street        AS logradouro,
        CAST(b.number AS STRING) AS numero,
        b.complement    AS complemento,
        b.neighborhood  AS bairro,
        b.city          AS cidade,
        b.state         AS estado,
        b.country       AS pais,
        LPAD(REGEXP_REPLACE(b.zipcode, '[^0-9]', ''), 8, '0') AS cep,
        STRING_AGG(DISTINCT
          CASE
            WHEN LENGTH(REGEXP_REPLACE(d.phone, r'[^0-9]', '')) > 11
              THEN REGEXP_REPLACE(REGEXP_REPLACE(d.phone, r'[^0-9]', ''), r'^55', '')
            ELSE REGEXP_REPLACE(d.phone, r'[^0-9]', '')
          END, ', ') AS telefones,
        a.dt_hr_update AS dt_hr_atualizacao,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_leads,'
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_leads_address,'
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_leads_optin,'
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_leads_phone',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_leads'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_leads` a
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_leads_address` b
        ON a.email = b.email
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_leads_optin` c
        ON a.email = c.email
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_leads_phone` d
        ON a.email = d.email
      WHERE a.email NOT LIKE '%test%'
        AND a.email NOT LIKE '%example%'
      GROUP BY
        a.email, a.name, a.cpf, a.cnpj, a.birth_date,
        b.street, b.number, b.complement, b.neighborhood,
        b.city, b.state, b.country, b.zipcode,
        a.dt_hr_update, b.dt_hr_update
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY a.email
        ORDER BY
          (CASE WHEN b.zipcode IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN b.street  IS NOT NULL THEN 1 ELSE 0 END) DESC,
          b.dt_hr_update DESC,
          a.dt_hr_update DESC
      ) = 1
    """;

    -- =====================================================================
    -- 2) tmp_customers_document_treated + tmp_customers
    --    Delegates CPF vs CNPJ classification to a UDF that returns a
    --    STRUCT<type, check, clear_data>.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_customers_document_treated AS
      SELECT
        LOWER(a.email) AS email,
        a.name AS nome,
        `""" || VAR_PRJ_TRUSTED || """.fn`.fn_check_document(a.cpf_cnpj).type       AS des_tipo_documento,
        `""" || VAR_PRJ_TRUSTED || """.fn`.fn_check_document(a.cpf_cnpj).`check`    AS des_check_documento,
        `""" || VAR_PRJ_TRUSTED || """.fn`.fn_check_document(a.cpf_cnpj).clear_data AS des_cpf_cnpj,
        REPLACE(REPLACE(REPLACE(a.active_channels, '[', ''), ']', ''), "'", '') AS canais,
        b.street        AS logradouro,
        b.number        AS numero,
        b.complement    AS complemento,
        b.neighborhood  AS bairro,
        b.city          AS cidade,
        b.state         AS estado,
        b.country       AS pais,
        LPAD(REGEXP_REPLACE(b.zipcode, '[^0-9]', ''), 8, '0') AS cep,
        STRING_AGG(DISTINCT
          CASE
            WHEN LENGTH(REGEXP_REPLACE(c.phone, r'[^0-9]', '')) > 11
              THEN REGEXP_REPLACE(REGEXP_REPLACE(c.phone, r'[^0-9]', ''), r'^55', '')
            ELSE REGEXP_REPLACE(c.phone, r'[^0-9]', '')
          END, ', ') AS telefones,
        a.dt_hr_update AS dt_hr_atualizacao,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_customers,'
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_customers_address,'
          '<PRJ_SENSITIVE_TRUSTED>.customer.tb_customers_contact',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_customers'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_customers` a
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_customers_address` b
        ON a.email = b.email
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.customer.tb_customers_contact` c
        ON a.email = c.email
      WHERE a.email NOT LIKE '%test%'
        AND a.email NOT LIKE '%example%'
      GROUP BY
        a.email, a.name, a.cpf_cnpj, a.active_channels,
        b.street, b.number, b.complement, b.neighborhood,
        b.city, b.state, b.country, b.zipcode, a.dt_hr_update
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY a.email
        ORDER BY
          (CASE WHEN b.zipcode IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN b.street  IS NOT NULL THEN 1 ELSE 0 END) DESC,
          a.dt_hr_update DESC
      ) = 1
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_customers AS
      SELECT
        email, nome,
        CASE WHEN des_tipo_documento = 'CPF'                       THEN des_cpf_cnpj END AS cpf,
        CASE WHEN des_tipo_documento IN ('CNPJ_NUM','CNPJ_ALFA')   THEN des_cpf_cnpj END AS cnpj,
        CASE
          WHEN des_tipo_documento IN ('CNPJ_NUM','CNPJ_ALFA') THEN 'CNPJ'
          WHEN des_tipo_documento = 'CPF'                     THEN 'CPF'
          ELSE 'N/A'
        END AS des_tipo_documento,
        canais, logradouro, numero, complemento, bairro, cidade, estado, pais, cep,
        telefones, dt_hr_atualizacao, des_linhagem_dado
      FROM tmp_customers_document_treated
    """;

    -- =====================================================================
    -- 3) tmp_partner_st_document_treated + tmp_partner_st
    --    Filters a sell-through partner-billing dataset for one brand.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_partner_st_document_treated AS
      SELECT
        INITCAP(t.customer_name_st) AS nome,
        `""" || VAR_PRJ_TRUSTED || """.fn`.fn_check_document(t.customer_cnpj_cpf_st).type       AS des_tipo_documento,
        `""" || VAR_PRJ_TRUSTED || """.fn`.fn_check_document(t.customer_cnpj_cpf_st).`check`    AS des_check_documento,
        `""" || VAR_PRJ_TRUSTED || """.fn`.fn_check_document(t.customer_cnpj_cpf_st).clear_data AS des_cpf_cnpj,
        CAST(NULL AS DATETIME) AS dt_hr_atualizacao,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.partner.tb_partner_billing',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_partner_st'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.partner.tb_partner_billing` t
      WHERE tp_view                = 'ST'
        AND brand_desc             = 'BRAND_X'
        AND customer_cnpj_cpf_st IS NOT NULL
        AND billing_date          <= CURRENT_DATE() - 1
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY t.customer_cnpj_cpf_st
        ORDER BY
          (CASE WHEN t.customer_zipcode_st      IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN t.customer_neighborhood_st IS NOT NULL THEN 1 ELSE 0 END) DESC,
          t.billing_date DESC
      ) = 1
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_partner_st AS
      SELECT
        nome,
        CASE WHEN des_tipo_documento = 'CPF'                     THEN des_cpf_cnpj END AS cpf,
        CASE WHEN des_tipo_documento IN ('CNPJ_NUM','CNPJ_ALFA') THEN des_cpf_cnpj END AS cnpj,
        dt_hr_atualizacao,
        des_linhagem_dado
      FROM tmp_partner_st_document_treated
    """;

    -- =====================================================================
    -- 4) tmp_union_leads_customers
    --    Pattern: UNION ALL + GROUP BY email + ARRAY_AGG(STRUCT(...) ORDER BY ... LIMIT 1)[OFFSET(0)].*
    --    picks the "best" address in a single query.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_union_leads_customers AS
      SELECT
        email,
        MAX(cpf)               AS cpf,
        MAX(cnpj)              AS cnpj,
        MAX(nome)              AS nome,
        MAX(base.dt_nascimento) AS dt_nascimento,
        STRING_AGG(DISTINCT TRIM(tel),   ', ') AS telefones,
        STRING_AGG(DISTINCT TRIM(canal), ', ') AS canais,
        MAX(dt_hr_atualizacao) AS dt_hr_atualizacao,
        ARRAY_AGG(
          STRUCT(logradouro, numero, complemento, bairro, cidade, estado, cep, pais)
          ORDER BY
            (CASE WHEN logradouro IS NOT NULL THEN 1 ELSE 0 END) DESC,
            (CASE WHEN cep        IS NOT NULL THEN 1 ELSE 0 END) DESC,
            (CASE WHEN bairro     IS NOT NULL THEN 1 ELSE 0 END) DESC
          LIMIT 1
        )[OFFSET(0)].*,
        MAX(des_linhagem_dado) AS des_linhagem_dado
      FROM (
        SELECT email, nome, cpf, cnpj, logradouro, numero, complemento, bairro, cidade,
               estado, cep, telefones, canais, dt_nascimento, pais, dt_hr_atualizacao,
               fn.fn_data_lineage(
                 des_linhagem_dado,
                 'prc_load_tb_unified_customer_record.tmp_leads',
                 CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_union_leads_customers'),
                 '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
               ) AS des_linhagem_dado
        FROM tmp_leads
        UNION ALL
        SELECT email, nome, cpf, cnpj, logradouro, numero, complemento, bairro, cidade,
               estado, cep, telefones, canais, CAST(NULL AS DATE) AS dt_nascimento, pais, dt_hr_atualizacao,
               fn.fn_data_lineage(
                 des_linhagem_dado,
                 'prc_load_tb_unified_customer_record.tmp_customers',
                 CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_union_leads_customers'),
                 '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
               ) AS des_linhagem_dado
        FROM tmp_customers
      ) AS base
      LEFT JOIN UNNEST(SPLIT(base.telefones, ',')) AS tel   ON TRUE
      LEFT JOIN UNNEST(SPLIT(base.canais,    ',')) AS canal ON TRUE
      GROUP BY email
    """;

    -- =====================================================================
    -- 5) tmp_inner_customers_partner + tmp_union_customers_partner
    --    Enriches with partner channel data (CPF or CNPJ match).
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_inner_customers_partner AS
      SELECT
        p.cpf,
        p.cnpj,
        CONCAT(a.canais, ', BRAND_X_ST') AS canais,
        a.* EXCEPT(canais, cpf, cnpj, des_linhagem_dado),
        fn.fn_data_lineage(
          CONCAT(IFNULL(p.des_linhagem_dado, ''), IFNULL(a.des_linhagem_dado, '')),
          'prc_load_tb_unified_customer_record.tmp_partner_st,prc_load_tb_unified_customer_record.tmp_union_leads_customers',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_inner_customers_partner'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_partner_st p
      INNER JOIN tmp_union_leads_customers a
        ON (p.cpf = a.cpf OR p.cnpj = a.cnpj)
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_union_customers_partner AS
      SELECT
        a.email, a.cpf, a.cnpj,
        COALESCE(a.nome, b.nome) AS nome,
        a.dt_nascimento, a.telefones,
        COALESCE(b.canais, a.canais) AS canais,
        a.logradouro, a.numero, a.complemento, a.bairro, a.cidade, a.estado, a.cep, a.pais,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado, ''), IFNULL(b.des_linhagem_dado, '')),
          'prc_load_tb_unified_customer_record.tmp_union_leads_customers,prc_load_tb_unified_customer_record.tmp_inner_customers_partner',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_union_customers_partner'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_union_leads_customers a
      LEFT JOIN tmp_inner_customers_partner b
        ON a.email = b.email
      UNION ALL
      SELECT
        a.email, b.cpf, b.cnpj,
        COALESCE(a.nome, b.nome) AS nome,
        a.dt_nascimento, a.telefones,
        'BRAND_X_ST' AS canais,
        a.logradouro, a.numero, a.complemento, a.bairro, a.cidade, a.estado, a.cep, a.pais,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado, ''), IFNULL(b.des_linhagem_dado, '')),
          'prc_load_tb_unified_customer_record.tmp_partner_st,prc_load_tb_unified_customer_record.tmp_union_leads_customers',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_union_customers_partner'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_partner_st b
      LEFT JOIN tmp_union_leads_customers a
        ON (b.cpf = a.cpf OR b.cnpj = a.cnpj)
      WHERE a.cpf IS NULL AND a.cnpj IS NULL
    """;

    -- =====================================================================
    -- 6) tmp_public_business_registry
    --    National business registry (CNPJ-based) with clustered temp table.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_public_business_registry
      CLUSTER BY email, cnpj
      AS
      SELECT DISTINCT
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(CAST(cnpj_code AS STRING), r'[^a-zA-Z0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$|^[a-zA-Z]+$')
            THEN NULL
          ELSE REGEXP_REPLACE(CAST(cnpj_code AS STRING), r'[^a-zA-Z0-9]', '')
        END AS cnpj,
        COALESCE(legal_name, trade_name) AS nome,
        LOWER(email) AS email,
        (
          SELECT STRING_AGG(DISTINCT tel, ', ')
          FROM UNNEST([
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_1 AS STRING), r'[^0-9]', ''), r'^55', ''),
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_2 AS STRING), r'[^0-9]', ''), r'^55', '')
          ]) AS tel
          WHERE tel IS NOT NULL AND tel != ''
        ) AS telefones,
        street            AS logradouro,
        CAST(number AS STRING) AS numero,
        complement        AS complemento,
        neighborhood      AS bairro,
        CAST(zipcode AS STRING) AS cep,
        municipality      AS cidade,
        state_code        AS estado,
        country           AS pais,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_TRUSTED>.business_registry.tb_public_business_registry',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_public_business_registry'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_TRUSTED || """.business_registry.tb_public_business_registry`
    """;

    -- =====================================================================
    -- 7) tmp_ecom_consumer
    --    Ecommerce consumer with:
    --      - CROSS JOIN UNNEST([residential, cellular]) for phone flatten
    --      - MAX(...) inside REGEXP_CONTAINS to reject all-same-digit CPF
    --      - Address picked via ARRAY_AGG STRUCT ORDER BY (top-1 pattern)
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_ecom_consumer
      CLUSTER BY email, cpf
      AS
      SELECT
        LOWER(email) AS email,
        CASE
          WHEN REGEXP_CONTAINS(MAX(REGEXP_REPLACE(cpf, r'[^0-9]', '')),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE MAX(REGEXP_REPLACE(cpf, r'[^0-9]', ''))
        END AS cpf,
        ARRAY_AGG(CONCAT(first_name, ' ', last_name)
                  ORDER BY LENGTH(CONCAT(first_name, ' ', last_name)) DESC
                  LIMIT 1)[OFFSET(0)] AS nome,
        MAX(birth_date) AS dt_nascimento,
        STRING_AGG(DISTINCT TRIM(tel), ', ') AS telefones,
        ARRAY_AGG(
          STRUCT(
            street                   AS logradouro,
            CAST(number AS STRING)   AS numero,
            complement               AS complemento,
            neighborhood             AS bairro,
            CAST(zipcode AS STRING)  AS cep,
            city                     AS cidade,
            state                    AS estado
          )
          ORDER BY
            (CASE WHEN street IS NOT NULL THEN 1 ELSE 0 END) DESC,
            dt_hr_update DESC
          LIMIT 1
        )[OFFSET(0)].*,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.ecom.tb_ecom_consumer',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_ecom_consumer'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.ecom.tb_ecom_consumer`
      CROSS JOIN UNNEST([
        CASE
          WHEN LENGTH(REGEXP_REPLACE(phone_residential, r'[^0-9]', '')) > 11
            THEN REGEXP_REPLACE(REGEXP_REPLACE(phone_residential, r'[^0-9]', ''), r'^55', '')
          ELSE REGEXP_REPLACE(phone_residential, r'[^0-9]', '')
        END,
        CASE
          WHEN LENGTH(REGEXP_REPLACE(phone_cellular, r'[^0-9]', '')) > 11
            THEN REGEXP_REPLACE(REGEXP_REPLACE(phone_cellular, r'[^0-9]', ''), r'^55', '')
          ELSE REGEXP_REPLACE(phone_cellular, r'[^0-9]', '')
        END
      ]) AS tel
      WHERE email IS NOT NULL
        AND organization_code = 1
      GROUP BY 1
    """;

    -- =====================================================================
    -- 8) tmp_enrichment_step_1
    --    Cascading COALESCE using nested CASE WHEN.
    --    Priority: current source (a) > b > c. Same rule applied per field.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_enrichment_step_1 AS
      SELECT
        CASE WHEN a.email IS NULL THEN
          (CASE WHEN b.email IS NULL THEN c.email ELSE b.email END)
        ELSE a.email END AS email,
        CASE WHEN a.cpf   IS NULL THEN b.cpf   ELSE a.cpf   END AS cpf,
        CASE WHEN a.cnpj  IS NULL THEN c.cnpj  ELSE a.cnpj  END AS cnpj,
        a.nome,
        COALESCE(a.dt_nascimento, b.dt_nascimento) AS dt_nascimento,
        (SELECT STRING_AGG(DISTINCT TRIM(tel), ', ')
         FROM UNNEST(SPLIT(CONCAT(IFNULL(a.telefones,''), ',',
                                   IFNULL(b.telefones,''), ',',
                                   IFNULL(c.telefones,'')), ',')) AS tel
         WHERE TRIM(tel) != ''
        ) AS telefones,
        a.canais,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.logradouro ELSE b.logradouro END)
        ELSE a.logradouro END AS logradouro,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.numero ELSE b.numero END)
        ELSE a.numero END AS numero,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.complemento ELSE b.complemento END)
        ELSE a.complemento END AS complemento,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.bairro ELSE b.bairro END)
        ELSE a.bairro END AS bairro,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.cidade ELSE b.cidade END)
        ELSE a.cidade END AS cidade,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.estado ELSE b.estado END)
        ELSE a.estado END AS estado,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.cep ELSE b.cep END)
        ELSE a.cep END AS cep,
        a.pais,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado,''),
                 IFNULL(b.des_linhagem_dado,''),
                 IFNULL(c.des_linhagem_dado,'')),
          'prc_load_tb_unified_customer_record.tmp_union_customers_partner,'
          'prc_load_tb_unified_customer_record.tmp_ecom_consumer,'
          'prc_load_tb_unified_customer_record.tmp_public_business_registry',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_enrichment_step_1'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_union_customers_partner a
      LEFT JOIN tmp_ecom_consumer b
        ON a.email = b.email OR a.cpf = b.cpf
      LEFT JOIN tmp_public_business_registry c
        ON a.email = c.email OR a.cnpj = c.cnpj
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY a.email, a.cpf, a.cnpj
        ORDER BY
          (CASE WHEN a.logradouro    IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN b.logradouro    IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN a.dt_nascimento IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN b.dt_nascimento IS NOT NULL THEN 1 ELSE 0 END) DESC
      ) = 1
    """;

    -- =====================================================================
    -- 9) tmp_reseller_eud + tmp_reseller_bot
    --    Two reseller sources with phone aggregation from three columns.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_reseller_eud AS
      SELECT
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(person_cpf, r'[^0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE REGEXP_REPLACE(person_cpf, r'[^0-9]', '')
        END AS cpf,
        LOWER(person_email)             AS email,
        INITCAP(person_full_name)       AS nome,
        birthday                        AS dt_nascimento,
        CASE
          WHEN INITCAP(street_name) = 'Cep Invalido Ir' THEN NULL
          WHEN INITCAP(street_name) = ''                THEN NULL
          ELSE INITCAP(street_name)
        END AS logradouro,
        CAST(street_number AS STRING)   AS numero,
        street_complement               AS complemento,
        CAST(street_zipcode AS STRING)  AS cep,
        neighborhood_name               AS bairro,
        city_name                       AS cidade,
        state_desc                      AS estado,
        (
          SELECT STRING_AGG(DISTINCT tel_clean, ', ')
          FROM UNNEST([
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_residential AS STRING), r'[^0-9]', ''), r'^55', ''),
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_contact     AS STRING), r'[^0-9]', ''), r'^55', ''),
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_cellular    AS STRING), r'[^0-9]', ''), r'^55', '')
          ]) AS tel_clean
          WHERE tel_clean IS NOT NULL AND tel_clean != ''
        ) AS telefones,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.reseller.tb_reseller_eud',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_reseller_eud'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.reseller.tb_reseller_eud`
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY REGEXP_REPLACE(person_cpf, r'[^0-9]', ''), LOWER(person_email)
        ORDER BY dt_hr_update DESC
      ) = 1
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_reseller_bot
      CLUSTER BY email, cpf
      AS
      SELECT
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(person_cpf, r'[^0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE REGEXP_REPLACE(person_cpf, r'[^0-9]', '')
        END AS cpf,
        INITCAP(person_full_name) AS nome,
        birthday                  AS dt_nascimento,
        LOWER(COALESCE(person_email, business_email)) AS email,
        (
          SELECT STRING_AGG(DISTINCT tel_clean, ', ')
          FROM UNNEST([
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_residential AS STRING), r'[^0-9]', ''), r'^55', ''),
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_contact     AS STRING), r'[^0-9]', ''), r'^55', ''),
            REGEXP_REPLACE(REGEXP_REPLACE(CAST(phone_cellular    AS STRING), r'[^0-9]', ''), r'^55', '')
          ]) AS tel_clean
          WHERE tel_clean IS NOT NULL AND tel_clean != ''
        ) AS telefones,
        CASE
          WHEN INITCAP(street_name) = 'Cep Invalido Ir' THEN NULL
          WHEN INITCAP(street_name) = ''                THEN NULL
          ELSE INITCAP(street_name)
        END AS logradouro,
        street_number      AS numero,
        street_complement  AS complemento,
        neighborhood_name  AS bairro,
        street_zipcode     AS cep,
        city_name          AS cidade,
        state_desc         AS estado,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.reseller.tb_reseller_bot',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_reseller_bot'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.reseller.tb_reseller_bot`
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY REGEXP_REPLACE(person_cpf, r'[^0-9]', ''), LOWER(person_email)
        ORDER BY dt_hr_update DESC
      ) = 1
    """;

    -- =====================================================================
    -- 10) tmp_enrichment_step_1_treated + tmp_enrichment_reseller
    --     Consolidates enrichment_step_1 by (email, cpf, cnpj) then merges
    --     with both reseller sources, keeping cascading COALESCE priorities.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_enrichment_step_1_treated AS
      SELECT
        email, cpf, cnpj,
        MAX(nome)          AS nome,
        MAX(dt_nascimento) AS dt_nascimento,
        STRING_AGG(DISTINCT TRIM(tel), ', ') AS telefones,
        STRING_AGG(DISTINCT canais,        ', ') AS canais,
        ARRAY_AGG(
          STRUCT(logradouro, numero, complemento, bairro, cidade, estado, cep, pais, dt_hr_atualizacao)
          ORDER BY
            (CASE WHEN logradouro IS NOT NULL THEN 1 ELSE 0 END) DESC,
            dt_hr_atualizacao DESC
          LIMIT 1
        )[OFFSET(0)].*,
        MAX(fn.fn_data_lineage(
          IFNULL(tmp_enrichment_step_1.des_linhagem_dado, ''),
          'prc_load_tb_unified_customer_record.tmp_enrichment_step_1',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_enrichment_step_1_treated'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        )) AS des_linhagem_dado
      FROM tmp_enrichment_step_1
      LEFT JOIN UNNEST(SPLIT(telefones, ',')) AS tel ON TRUE
      GROUP BY email, cpf, cnpj
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_enrichment_reseller AS
      SELECT
        CASE WHEN a.email IS NULL THEN
          (CASE WHEN b.email IS NULL THEN c.email ELSE b.email END)
        ELSE a.email END AS email,
        CASE WHEN a.cpf IS NULL THEN
          (CASE WHEN b.cpf IS NULL THEN c.cpf ELSE b.cpf END)
        ELSE a.cpf END AS cpf,
        a.cnpj AS cnpj,
        a.nome,
        COALESCE(a.dt_nascimento, b.dt_nascimento) AS dt_nascimento,
        (SELECT STRING_AGG(DISTINCT TRIM(tel), ', ')
         FROM UNNEST(SPLIT(CONCAT(IFNULL(a.telefones,''), ',',
                                   IFNULL(b.telefones,''), ',',
                                   IFNULL(c.telefones,'')), ',')) AS tel
         WHERE TRIM(tel) != ''
        ) AS telefones,
        a.canais,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.logradouro ELSE b.logradouro END)
        ELSE a.logradouro END AS logradouro,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.numero ELSE b.numero END)
        ELSE a.numero END AS numero,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.complemento ELSE b.complemento END)
        ELSE a.complemento END AS complemento,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.bairro ELSE b.bairro END)
        ELSE a.bairro END AS bairro,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.cidade ELSE b.cidade END)
        ELSE a.cidade END AS cidade,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.estado ELSE b.estado END)
        ELSE a.estado END AS estado,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.cep ELSE b.cep END)
        ELSE a.cep END AS cep,
        a.pais,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado,''),
                 IFNULL(b.des_linhagem_dado,''),
                 IFNULL(c.des_linhagem_dado,'')),
          'prc_load_tb_unified_customer_record.tmp_enrichment_step_1_treated,'
          'prc_load_tb_unified_customer_record.tmp_reseller_bot,'
          'prc_load_tb_unified_customer_record.tmp_reseller_eud',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_enrichment_reseller'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_enrichment_step_1_treated a
      LEFT JOIN tmp_reseller_bot b
        ON a.email = b.email OR a.cpf = b.cpf
      LEFT JOIN tmp_reseller_eud c
        ON a.email = c.email OR a.cpf = c.cpf
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY a.email, a.cpf, a.cnpj
        ORDER BY
          (CASE WHEN a.logradouro    IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN b.logradouro    IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN a.dt_nascimento IS NOT NULL THEN 1 ELSE 0 END) DESC,
          (CASE WHEN b.dt_nascimento IS NOT NULL THEN 1 ELSE 0 END) DESC
      ) = 1
    """;

    -- =====================================================================
    -- 11) tmp_marketplace_phone + tmp_marketplace
    --     Marketplace source composed of 8 related tables. Uses SAFE.DATE
    --     to safely build a birth date from separate year/month/day fields.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_marketplace_phone AS
      SELECT
        business_code,
        phone_code,
        CASE
          WHEN LENGTH(REGEXP_REPLACE(phone_number, r'[^0-9]', '')) > 11
            THEN REGEXP_REPLACE(REGEXP_REPLACE(phone_number, r'[^0-9]', ''), r'^55', '')
          ELSE REGEXP_REPLACE(phone_number, r'[^0-9]', '')
        END AS telefone,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_TRUSTED>.marketplace.tb_business_phone',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_marketplace_phone'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_TRUSTED || """.marketplace.tb_business_phone`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY business_code ORDER BY phone_code DESC) = 1
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_marketplace AS
      SELECT DISTINCT
        LOWER(u.email) AS email,
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(pf.cpf, r'[^0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE REGEXP_REPLACE(pf.cpf, r'[^0-9]', '')
        END AS cpf,
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(pj.cnpj, r'[^a-zA-Z0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$|^[a-zA-Z]+$')
            THEN NULL
          ELSE REGEXP_REPLACE(pj.cnpj, r'[^a-zA-Z0-9]', '')
        END AS cnpj,
        emp.employee_name AS nome,
        SAFE.DATE(birth_year, birth_month, birth_day) AS dt_nascimento,
        ARRAY_TO_STRING(
          ARRAY(
            SELECT DISTINCT t
            FROM UNNEST([
              tel.telefone,
              CASE
                WHEN LENGTH(REGEXP_REPLACE(u.cellular, r'[^0-9]', '')) > 11
                  THEN REGEXP_REPLACE(REGEXP_REPLACE(u.cellular, r'[^0-9]', ''), r'^55', '')
                ELSE REGEXP_REPLACE(u.cellular, r'[^0-9]', '')
              END
            ]) AS t
            WHERE t IS NOT NULL AND t != ''
          ), ', '
        ) AS telefones,
        CASE WHEN TRIM(street) = '' THEN NULL ELSE INITCAP(street) END AS logradouro,
        street_number     AS numero,
        street_complement AS complemento,
        neighborhood      AS bairro,
        city              AS cidade,
        uf.state_abbr     AS estado,
        CASE
          WHEN LENGTH(REGEXP_REPLACE(zipcode, r'\\D', '')) = 8 THEN REGEXP_REPLACE(zipcode, r'\\D', '')
          WHEN LENGTH(REGEXP_REPLACE(zipcode, r'\\D', '')) = 7 THEN LPAD(REGEXP_REPLACE(zipcode, r'\\D', ''), 8, '0')
          ELSE NULL
        END AS cep,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_TRUSTED>.marketplace.tb_business,<PRJ_SENSITIVE_TRUSTED>.marketplace.tb_business_pf,'
          '<PRJ_TRUSTED>.marketplace.tb_business_pj,<PRJ_TRUSTED>.marketplace.tb_business_address,'
          '<PRJ_TRUSTED>.marketplace.tb_state,prc_load_tb_unified_customer_record.tmp_marketplace_phone,'
          '<PRJ_SENSITIVE_TRUSTED>.marketplace.tb_employee,<PRJ_SENSITIVE_TRUSTED>.marketplace.tb_user',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_marketplace'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM      `""" || VAR_PRJ_TRUSTED           || """.marketplace.tb_business`         business
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.marketplace.tb_business_pf`      pf
        ON business.business_code = pf.business_code
      LEFT JOIN `""" || VAR_PRJ_TRUSTED           || """.marketplace.tb_business_pj`      pj
        ON business.business_code = pj.business_code
      LEFT JOIN `""" || VAR_PRJ_TRUSTED           || """.marketplace.tb_business_address` address
        ON address.business_code = business.business_code
      LEFT JOIN `""" || VAR_PRJ_TRUSTED           || """.marketplace.tb_state`            uf
        ON address.state_code = uf.state_code
      LEFT JOIN tmp_marketplace_phone tel
        ON tel.business_code = business.business_code
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.marketplace.tb_employee`         emp
        ON emp.employee_code = business.creator_employee_code
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.marketplace.tb_user`             u
        ON u.user_code = emp.user_code
      WHERE DATE(business.dt_hr_creation) <= CURRENT_DATE() - 1
        AND (u.email IS NOT NULL OR pf.cpf IS NOT NULL OR pj.cnpj IS NOT NULL)
    """;

    -- =====================================================================
    -- 12) tmp_loyalty
    --     Loyalty participants joined with the identity master (CPF-only)
    --     with several sanity filters on the address text.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_loyalty AS
      SELECT
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(document_number, r'[^0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE REGEXP_REPLACE(document_number, r'[^0-9]', '')
        END AS cpf,
        CASE WHEN registry.email = '' THEN NULL ELSE LOWER(TRIM(registry.email)) END AS email,
        INITCAP(first_last_name) AS nome,
        DATE(dt_hr_birth) AS dt_nascimento,
        CASE
          WHEN LENGTH(REGEXP_REPLACE(idmaster.cellular, r'[^0-9]', '')) > 11
            THEN REGEXP_REPLACE(REGEXP_REPLACE(idmaster.cellular, r'[^0-9]', ''), r'^55', '')
          ELSE REGEXP_REPLACE(idmaster.cellular, r'[^0-9]', '')
        END AS telefone,
        CASE
          WHEN INITCAP(TRIM(registry.street)) IN ('Nao Informado', 'Endereco Invalido') THEN NULL
          WHEN TRIM(registry.street) = '' THEN NULL
          ELSE INITCAP(TRIM(registry.street))
        END AS logradouro,
        INITCAP(registry.street_number)    AS numero,
        INITCAP(registry.street_complement) AS complemento,
        INITCAP(registry.neighborhood)     AS bairro,
        registry.zipcode                   AS cep,
        INITCAP(registry.city)             AS cidade,
        -- Region normalization: only 2-letter Brazilian state codes are kept.
        CASE UPPER(registry.state)
          WHEN 'AC' THEN 'AC' WHEN 'AL' THEN 'AL' WHEN 'AM' THEN 'AM' WHEN 'AP' THEN 'AP'
          WHEN 'BA' THEN 'BA' WHEN 'CE' THEN 'CE' WHEN 'DF' THEN 'DF' WHEN 'ES' THEN 'ES'
          WHEN 'GO' THEN 'GO' WHEN 'MA' THEN 'MA' WHEN 'MG' THEN 'MG' WHEN 'MS' THEN 'MS'
          WHEN 'MT' THEN 'MT' WHEN 'PA' THEN 'PA' WHEN 'PB' THEN 'PB' WHEN 'PE' THEN 'PE'
          WHEN 'PI' THEN 'PI' WHEN 'PR' THEN 'PR' WHEN 'RJ' THEN 'RJ' WHEN 'RN' THEN 'RN'
          WHEN 'RO' THEN 'RO' WHEN 'RR' THEN 'RR' WHEN 'RS' THEN 'RS' WHEN 'SC' THEN 'SC'
          WHEN 'SE' THEN 'SE' WHEN 'SP' THEN 'SP' WHEN 'TO' THEN 'TO'
          ELSE NULL
        END AS estado,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.loyalty.tb_loyalty_participants,<PRJ_SENSITIVE_TRUSTED>.identity.tb_identity_master',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_loyalty'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM      `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.loyalty.tb_loyalty_participants` registry
      LEFT JOIN `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.identity.tb_identity_master`     idmaster
        ON REGEXP_REPLACE(document_number, r'[^0-9]', '') = REGEXP_REPLACE(idmaster.person_cpf, r'[^0-9]', '')
      WHERE registry.business_unit = 'BU_1'
        AND LOWER(registry.street) <> 'streetaddress'
        AND registry.email IS NOT NULL
        AND registry.email NOT LIKE '%test%'
        AND registry.email NOT LIKE '%noemail%'
        AND document_type <> 'TELEPHONE'
        AND LENGTH(REGEXP_REPLACE(registry.document_number, r'[^0-9]', '')) = 11
        AND idmaster.person_cpf IS NOT NULL
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY registry.document_number, registry.email
        ORDER BY DATETIME(registry.dt_hr_last_modification) DESC
      ) = 1
    """;

    -- =====================================================================
    -- 13) tmp_enrichment_marketplace_loyalty
    --     Merges the reseller enrichment with marketplace + loyalty.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_enrichment_marketplace_loyalty AS
      SELECT DISTINCT
        a.email,
        CASE WHEN a.cpf IS NULL THEN
          (CASE WHEN b.cpf IS NULL THEN c.cpf ELSE b.cpf END)
        ELSE a.cpf END AS cpf,
        CASE WHEN a.cnpj IS NULL THEN b.cnpj ELSE a.cnpj END AS cnpj,
        CASE WHEN a.nome IS NULL THEN
          (CASE WHEN b.nome IS NULL THEN c.nome ELSE b.nome END)
        ELSE a.nome END AS nome,
        CASE WHEN a.dt_nascimento IS NULL THEN
          (CASE WHEN b.dt_nascimento IS NULL THEN c.dt_nascimento ELSE b.dt_nascimento END)
        ELSE a.dt_nascimento END AS dt_nascimento,
        (SELECT STRING_AGG(DISTINCT TRIM(tel), ', ')
         FROM UNNEST(SPLIT(CONCAT(IFNULL(a.telefones,''), ',',
                                   IFNULL(b.telefones,''), ',',
                                   IFNULL(c.telefone,'')), ',')) AS tel
         WHERE TRIM(tel) != ''
        ) AS telefones,
        a.canais,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.logradouro ELSE b.logradouro END)
        ELSE a.logradouro END AS logradouro,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.numero ELSE b.numero END)
        ELSE a.numero END AS numero,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.complemento ELSE b.complemento END)
        ELSE a.complemento END AS complemento,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.bairro ELSE b.bairro END)
        ELSE a.bairro END AS bairro,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.cidade ELSE b.cidade END)
        ELSE a.cidade END AS cidade,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.estado ELSE b.estado END)
        ELSE a.estado END AS estado,
        CASE WHEN a.logradouro IS NULL THEN
          (CASE WHEN b.logradouro IS NULL THEN c.cep ELSE b.cep END)
        ELSE a.cep END AS cep,
        a.pais,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado,''),
                 IFNULL(b.des_linhagem_dado,''),
                 IFNULL(c.des_linhagem_dado,'')),
          'prc_load_tb_unified_customer_record.tmp_enrichment_reseller,'
          'prc_load_tb_unified_customer_record.tmp_marketplace,'
          'prc_load_tb_unified_customer_record.tmp_loyalty',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_enrichment_marketplace_loyalty'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_enrichment_reseller a
      LEFT JOIN tmp_marketplace b
        ON  (a.email = b.email)
        AND (a.cpf = b.cpf OR a.cnpj = b.cnpj)
      LEFT JOIN tmp_loyalty c
        ON a.cpf = c.cpf OR a.email = c.email
    """;

    -- =====================================================================
    -- 14) tmp_ecom_customers + tmp_enrichment_ecom + tmp_ecom_dedup
    --     Final ecommerce enrichment layer, followed by a dedup that keeps
    --     the most complete record per (email, cpf, cnpj) via ARRAY_AGG
    --     top-1 struct.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_ecom_customers AS
      SELECT
        NULLIF(TRIM(email), '') AS email,
        CASE
          WHEN LENGTH(REGEXP_REPLACE(
                        COALESCE(NULLIF(TRIM(phone), ''), NULLIF(TRIM(phone_cellular), '')),
                        r'[^0-9]', '')) > 11
            THEN REGEXP_REPLACE(REGEXP_REPLACE(
                    COALESCE(NULLIF(TRIM(phone), ''), NULLIF(TRIM(phone_cellular), '')),
                    r'[^0-9]', ''), r'^55', '')
          ELSE REGEXP_REPLACE(
                    COALESCE(NULLIF(TRIM(phone), ''), NULLIF(TRIM(phone_cellular), '')),
                    r'[^0-9]', '')
        END AS telefone,
        CONCAT(customer_name, ' ', last_name) AS nome,
        CASE
          WHEN REGEXP_CONTAINS(REGEXP_REPLACE(NULLIF(TRIM(cpf), ''), r'[^0-9]', ''),
                               r'^0+$|^1+$|^2+$|^3+$|^4+$|^5+$|^6+$|^7+$|^8+$|^9+$')
            THEN NULL
          ELSE REGEXP_REPLACE(NULLIF(TRIM(cpf), ''), r'[^0-9]', '')
        END AS cpf,
        birth_date AS dt_nascimento,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_SENSITIVE_TRUSTED>.ecom.tb_ecom_customers',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_ecom_customers'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_SENSITIVE_TRUSTED || """.ecom.tb_ecom_customers`
      WHERE email NOT LIKE '%*%'
        AND email     LIKE '%@%'
        AND NULLIF(TRIM(cpf), '') IS NOT NULL
        AND email NOT LIKE '%anonymized%'
        AND email NOT LIKE '%privaterelay%'
        AND COALESCE(NULLIF(TRIM(phone), ''), NULLIF(TRIM(phone_cellular), '')) IS NOT NULL
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY email ORDER BY dt_hr_update DESC
      ) = 1
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_enrichment_ecom AS
      SELECT
        CASE WHEN a.email IS NULL THEN b.email ELSE a.email END AS email,
        CASE WHEN a.cpf   IS NULL THEN b.cpf   ELSE a.cpf   END AS cpf,
        a.cnpj,
        a.nome,
        CASE WHEN a.dt_nascimento IS NULL THEN b.dt_nascimento ELSE a.dt_nascimento END AS dt_nascimento,
        (SELECT STRING_AGG(DISTINCT TRIM(tel), ', ')
         FROM UNNEST(SPLIT(CONCAT(IFNULL(a.telefones,''), ',',
                                   IFNULL(b.telefone,''), ','), ',')) AS tel
         WHERE TRIM(tel) != ''
           AND LENGTH(REGEXP_REPLACE(tel, r'[^0-9]', '')) >= 10
        ) AS telefones,
        a.canais, a.logradouro, a.numero, a.complemento, a.bairro, a.cidade,
        a.estado, a.cep, a.pais, a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado,''), IFNULL(b.des_linhagem_dado,'')),
          'prc_load_tb_unified_customer_record.tmp_enrichment_marketplace_loyalty,'
          'prc_load_tb_unified_customer_record.tmp_ecom_customers',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_enrichment_ecom'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_enrichment_marketplace_loyalty a
      LEFT JOIN tmp_ecom_customers b
        ON a.email = b.email OR a.cpf = b.cpf
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_ecom_dedup AS
      SELECT
        email, cpf, cnpj,
        STRING_AGG(DISTINCT canais, ', ') AS canais,
        ARRAY_AGG(
          STRUCT(nome, dt_nascimento, telefones, logradouro, numero, complemento,
                 bairro, cidade, estado, pais, cep, dt_hr_atualizacao)
          ORDER BY
            (CASE WHEN nome       IS NOT NULL THEN 1 ELSE 0 END) DESC,
            (CASE WHEN logradouro IS NOT NULL THEN 1 ELSE 0 END) DESC,
            dt_hr_atualizacao DESC
          LIMIT 1
        )[OFFSET(0)].*,
        MAX(fn.fn_data_lineage(
          des_linhagem_dado,
          'prc_load_tb_unified_customer_record.tmp_enrichment_ecom',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_ecom_dedup'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        )) AS des_linhagem_dado
      FROM tmp_enrichment_ecom
      GROUP BY 1, 2, 3
    """;

    -- =====================================================================
    -- 15) tmp_phonebook_treatments
    --     Final address / phone / state normalization.
    --     Highlights:
    --       - SPLIT + SAFE_OFFSET to extract primary / secondary / other phones
    --       - ARRAY_SLICE to keep every phone beyond the second one
    --       - NORMALIZE(x, NFD) + REGEXP_REPLACE to compare state names
    --         irrespective of accents/casing/whitespace
    --       - Full state name → 2-letter abbreviation dictionary in SQL
    --       - Country inferred from state code (Brazil detection)
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_phonebook_treatments AS
      SELECT
        a.email, a.cpf, a.cnpj, a.canais,
        SPLIT(a.telefones, ',')[SAFE_OFFSET(0)] AS tel_principal,
        SPLIT(a.telefones, ',')[SAFE_OFFSET(1)] AS tel_secundario,
        ARRAY_TO_STRING(
          ARRAY_SLICE(SPLIT(a.telefones, ','), 2, ARRAY_LENGTH(SPLIT(a.telefones, ','))), ','
        ) AS tel_outros,
        INITCAP(a.nome) AS nome,
        a.dt_nascimento,
        INITCAP(a.logradouro) AS logradouro,
        a.numero,
        INITCAP(a.complemento) AS complemento,
        INITCAP(a.bairro)      AS bairro,
        INITCAP(a.cidade)      AS cidade,
        CASE
          WHEN LENGTH(a.estado) > 2 THEN (
            CASE UPPER(REGEXP_REPLACE(NORMALIZE(a.estado, NFD), r'[^a-zA-Z0-9]', ''))
              WHEN 'ACRE'             THEN 'AC'
              WHEN 'ALAGOAS'          THEN 'AL'
              WHEN 'AMAPA'            THEN 'AP'
              WHEN 'AMAZONAS'         THEN 'AM'
              WHEN 'CEARA'            THEN 'CE'
              WHEN 'BAHIA'            THEN 'BA'
              WHEN 'DISTRITOFEDERAL'  THEN 'DF'
              WHEN 'ESPIRITOSANTO'    THEN 'ES'
              WHEN 'GOIAS'            THEN 'GO'
              WHEN 'MARANHAO'         THEN 'MA'
              WHEN 'MATOGROSSO'       THEN 'MT'
              WHEN 'MATOGROSSODOSUL'  THEN 'MS'
              WHEN 'MINASGERAIS'      THEN 'MG'
              WHEN 'PARA'             THEN 'PA'
              WHEN 'PARAIBA'          THEN 'PB'
              WHEN 'PARANA'           THEN 'PR'
              WHEN 'PERNAMBUCO'       THEN 'PE'
              WHEN 'PIAUI'            THEN 'PI'
              WHEN 'RIODEJANEIRO'     THEN 'RJ'
              WHEN 'RIOGRANDEDONORTE' THEN 'RN'
              WHEN 'RIOGRANDEDOSUL'   THEN 'RS'
              WHEN 'RONDONIA'         THEN 'RO'
              WHEN 'RORAIMA'          THEN 'RR'
              WHEN 'SANTACATARINA'    THEN 'SC'
              WHEN 'SAOPAULO'         THEN 'SP'
              WHEN 'SERGIPE'          THEN 'SE'
              WHEN 'TOCANTINS'        THEN 'TO'
            END
          )
          ELSE UPPER(a.estado)
        END AS estado,
        a.cep,
        CASE
          WHEN LOWER(a.pais) IN ('brasil', 'brazil', 'br')
            OR UPPER(a.estado) IN ('AC','AL','AP','AM','BA','CE','DF','ES','GO','MA','MT','MS',
                                    'MG','PA','PB','PR','PE','PI','RJ','RN','RS','RO','RR','SC',
                                    'SP','SE','TO')
            OR UPPER(REGEXP_REPLACE(NORMALIZE(a.estado, NFD), r'[^a-zA-Z0-9]', '')) IN (
                  'ACRE','ALAGOAS','AMAPA','AMAZONAS','CEARA','BAHIA','DISTRITOFEDERAL',
                  'ESPIRITOSANTO','GOIAS','MARANHAO','MATOGROSSO','MATOGROSSODOSUL',
                  'MINASGERAIS','PARA','PARAIBA','PARANA','PERNAMBUCO','PIAUI',
                  'RIODEJANEIRO','RIOGRANDEDONORTE','RIOGRANDEDOSUL','RONDONIA','RORAIMA',
                  'SANTACATARINA','SAOPAULO','SERGIPE','TOCANTINS')
          THEN 'BR'
          ELSE a.pais
        END AS pais,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          des_linhagem_dado,
          'prc_load_tb_unified_customer_record.tmp_ecom_dedup',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_phonebook_treatments'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_ecom_dedup a
      QUALIFY ROW_NUMBER() OVER (PARTITION BY email, cpf, cnpj) = 1
    """;

    -- =====================================================================
    -- 16) tmp_geo_identifier
    --     Loads only the latest version of the geo master and normalizes
    --     the state field the same way as tmp_phonebook_treatments to allow
    --     an accent-insensitive join.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_geo_identifier AS
      SELECT DISTINCT
        UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(city),        NFD), r'[^a-zA-Z0-9]', '')) AS cidade,
        UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(neighborhood), NFD), r'[^a-zA-Z0-9]', '')) AS bairro,
        CASE
          WHEN LENGTH(uf) > 2 THEN (
            CASE UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(uf), NFD), r'[^a-zA-Z0-9]', ''))
              WHEN 'ACRE'             THEN 'AC' WHEN 'ALAGOAS'          THEN 'AL'
              WHEN 'AMAPA'            THEN 'AP' WHEN 'AMAZONAS'         THEN 'AM'
              WHEN 'CEARA'            THEN 'CE' WHEN 'BAHIA'            THEN 'BA'
              WHEN 'DISTRITOFEDERAL'  THEN 'DF' WHEN 'ESPIRITOSANTO'    THEN 'ES'
              WHEN 'GOIAS'            THEN 'GO' WHEN 'MARANHAO'         THEN 'MA'
              WHEN 'MATOGROSSO'       THEN 'MT' WHEN 'MATOGROSSODOSUL'  THEN 'MS'
              WHEN 'MINASGERAIS'      THEN 'MG' WHEN 'PARA'             THEN 'PA'
              WHEN 'PARAIBA'          THEN 'PB' WHEN 'PARANA'           THEN 'PR'
              WHEN 'PERNAMBUCO'       THEN 'PE' WHEN 'PIAUI'            THEN 'PI'
              WHEN 'RIODEJANEIRO'     THEN 'RJ' WHEN 'RIOGRANDEDONORTE' THEN 'RN'
              WHEN 'RIOGRANDEDOSUL'   THEN 'RS' WHEN 'RONDONIA'         THEN 'RO'
              WHEN 'RORAIMA'          THEN 'RR' WHEN 'SANTACATARINA'    THEN 'SC'
              WHEN 'SAOPAULO'         THEN 'SP' WHEN 'SERGIPE'          THEN 'SE'
              WHEN 'TOCANTINS'        THEN 'TO'
            END
          )
          ELSE UPPER(TRIM(uf))
        END AS uf,
        neighborhood_code AS cod_bairro,
        city_code         AS cod_cidade,
        fn.fn_data_lineage(
          NULL,
          '<PRJ_TRUSTED>.geo.tb_geo_identifier',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_geo_identifier'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM `""" || VAR_PRJ_TRUSTED || """.geo.tb_geo_identifier`
      WHERE version_number = (
        SELECT MAX(version_number) FROM `""" || VAR_PRJ_TRUSTED || """.geo.tb_geo_identifier`
      )
    """;

    -- =====================================================================
    -- 17) tmp_phonebook_final_tels + tmp_phonebook_final + tmp_unified_record
    --     Attaches geo codes, drops empty phones, builds a composite key
    --     'email|cpf|cnpj' and final dedup.
    -- =====================================================================
    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_phonebook_final_tels AS
      SELECT
        REPLACE(a.email, ' ', '') AS email,
        REPLACE(a.cpf,   ' ', '') AS cpf,
        REPLACE(a.cnpj,  ' ', '') AS cnpj,
        a.nome, a.canais,
        NULLIF(a.tel_principal,  '') AS tel_principal,
        NULLIF(a.tel_secundario, '') AS tel_secundario,
        NULLIF(a.tel_outros,     '') AS tel_outros,
        a.dt_nascimento, a.logradouro, a.numero, a.complemento,
        a.bairro, a.cidade, a.estado, a.cep, a.pais,
        b.cod_bairro,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado,''), IFNULL(b.des_linhagem_dado,'')),
          'prc_load_tb_unified_customer_record.tmp_phonebook_treatments,'
          'prc_load_tb_unified_customer_record.tmp_geo_identifier',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_phonebook_final_tels'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_phonebook_treatments a
      LEFT JOIN tmp_geo_identifier b
        ON UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(a.bairro), NFD), r'[^a-zA-Z0-9]', '')) = b.bairro
       AND UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(a.cidade), NFD), r'[^a-zA-Z0-9]', '')) = b.cidade
       AND UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(a.estado), NFD), r'[^a-zA-Z0-9]', '')) = b.uf
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_phonebook_final AS
      SELECT
        CURRENT_TIMESTAMP() AS dt_hr_atualizacao_chave_unica,
        CONCAT(IFNULL(a.email,''), '|', IFNULL(a.cpf,''), '|', IFNULL(a.cnpj,'')) AS cod_chave_unica,
        a.email, a.cpf, a.cnpj, a.nome, a.canais,
        a.tel_principal, a.tel_secundario, a.tel_outros,
        a.dt_nascimento, a.logradouro, a.numero, a.complemento,
        a.bairro, a.cidade, a.estado, a.cep, a.pais,
        a.cod_bairro, b.cod_cidade,
        a.dt_hr_atualizacao,
        fn.fn_data_lineage(
          CONCAT(IFNULL(a.des_linhagem_dado,''), IFNULL(b.des_linhagem_dado,'')),
          'prc_load_tb_unified_customer_record.tmp_phonebook_final_tels,'
          'prc_load_tb_unified_customer_record.tmp_geo_identifier',
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_phonebook_final'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_phonebook_final_tels a
      LEFT JOIN tmp_geo_identifier b
        ON UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(a.cidade), NFD), r'[^a-zA-Z0-9]', '')) = b.cidade
       AND UPPER(REGEXP_REPLACE(NORMALIZE(TRIM(a.estado), NFD), r'[^a-zA-Z0-9]', '')) = b.uf
      WHERE canais IS NOT NULL
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY email, nome, cpf, cnpj, canais, tel_principal, tel_secundario,
                     tel_outros, dt_nascimento, logradouro, numero, complemento,
                     bairro, cidade, estado, cep, pais
      ) = 1
    """;

    EXECUTE IMMEDIATE """
      CREATE TEMP TABLE tmp_unified_record AS
      SELECT
        dt_hr_atualizacao_chave_unica,
        cod_chave_unica,
        email        AS email_cadastro,
        cpf          AS cpf_cadastro,
        cnpj         AS cnpj_cadastro,
        nome         AS nome_cadastro,
        canais       AS des_canais,
        tel_principal, tel_secundario, tel_outros,
        dt_nascimento,
        logradouro   AS logradouro_cadastro,
        numero       AS nr_logradouro_cadastro,
        complemento  AS compl_logradouro_cadastro,
        bairro       AS bairro_cadastro,
        cidade       AS cidade_cadastro,
        estado       AS estado_cadastro,
        cep          AS cep_cadastro,
        pais         AS pais_cadastro,
        cod_bairro,
        cod_cidade,
        dt_hr_atualizacao,
        fn.fn_data_lineage(
          des_linhagem_dado,
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_phonebook_final'),
          CONCAT('"""||VAR_PROCEDURE||"""', '.tmp_unified_record'),
          '"""||VAR_PROCEDURE||"""', '"""||VAR_DAG||"""', NULL, NULL
        ) AS des_linhagem_dado
      FROM tmp_phonebook_final
      WHERE cod_chave_unica <> '||'
    """;

    -- =====================================================================
    -- 18) MERGE into the target table (idempotent upsert).
    -- =====================================================================
    EXECUTE IMMEDIATE """
      MERGE INTO `"""|| VAR_PRJ_SENSITIVE_TRUSTED ||"""."""|| VAR_TABLE ||"""` AS tgt
      USING tmp_unified_record AS src
        ON src.cod_chave_unica = tgt.cod_chave_unica
      WHEN MATCHED THEN UPDATE SET
        tgt.dt_hr_atualizacao_chave_unica = src.dt_hr_atualizacao_chave_unica,
        tgt.cod_chave_unica               = src.cod_chave_unica,
        tgt.email_cadastro                = src.email_cadastro,
        tgt.cpf_cadastro                  = src.cpf_cadastro,
        tgt.cnpj_cadastro                 = src.cnpj_cadastro,
        tgt.nome_cadastro                 = src.nome_cadastro,
        tgt.des_canais                    = src.des_canais,
        tgt.tel_principal                 = src.tel_principal,
        tgt.tel_secundario                = src.tel_secundario,
        tgt.tel_outros                    = src.tel_outros,
        tgt.dt_nascimento                 = src.dt_nascimento,
        tgt.logradouro_cadastro           = src.logradouro_cadastro,
        tgt.nr_logradouro_cadastro        = src.nr_logradouro_cadastro,
        tgt.compl_logradouro_cadastro     = src.compl_logradouro_cadastro,
        tgt.bairro_cadastro               = src.bairro_cadastro,
        tgt.cidade_cadastro               = src.cidade_cadastro,
        tgt.estado_cadastro               = src.estado_cadastro,
        tgt.cep_cadastro                  = src.cep_cadastro,
        tgt.pais_cadastro                 = src.pais_cadastro,
        tgt.cod_bairro                    = src.cod_bairro,
        tgt.cod_cidade                    = src.cod_cidade,
        tgt.dt_hr_atualizacao             = src.dt_hr_atualizacao,
        tgt.des_linhagem_dado             = src.des_linhagem_dado
      WHEN NOT MATCHED THEN INSERT VALUES (
        src.dt_hr_atualizacao_chave_unica, src.cod_chave_unica,
        src.email_cadastro, src.cpf_cadastro, src.cnpj_cadastro, src.nome_cadastro,
        src.des_canais, src.tel_principal, src.tel_secundario, src.tel_outros,
        src.dt_nascimento, src.logradouro_cadastro, src.nr_logradouro_cadastro,
        src.compl_logradouro_cadastro, src.bairro_cadastro, src.cidade_cadastro,
        src.estado_cadastro, src.cep_cadastro, src.pais_cadastro,
        src.cod_bairro, src.cod_cidade, src.dt_hr_atualizacao, src.des_linhagem_dado
      );
    """;

    -- Success path: record rows affected and clean exit message.
    CALL sp.prc_log_exec(VAR_TABLE, VAR_TS_START, @@row_count, VAR_PROCEDURE, @@error.message, VAR_PRJ_TRUSTED);

  EXCEPTION WHEN ERROR THEN
    -- Failure path: log the same audit row with the captured error, then re-raise.
    CALL sp.prc_log_exec(VAR_TABLE, VAR_TS_START, @@row_count, VAR_PROCEDURE, @@error.message, VAR_PRJ_TRUSTED);
    RAISE USING MESSAGE = @@error.message;
  END;
END;

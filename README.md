# BigQuery Stored Procedure — Unified Customer Record (Customer 360)

Portfolio-ready BigQuery **stored procedure** that consolidates customer data
from **10+ heterogeneous source tables** into a single golden record (Customer
360), performing:

- Multi-source **entity resolution** by e-mail / national ID (CPF / CNPJ).
- **Cascading enrichment** using `COALESCE`-style hierarchies across sources.
- **Deterministic deduplication** via `QUALIFY ROW_NUMBER() OVER (...)`.
- Robust **data cleansing** through regex, `NORMALIZE(x, NFD)`, `LPAD`, and
  domain-specific rules (invalid CPF/CNPJ, phone country code, empty strings).
- Idempotent load via `MERGE INTO ... WHEN MATCHED / WHEN NOT MATCHED`.
- **Structured error handling** with `EXCEPTION WHEN ERROR THEN ... RAISE`.
- End-to-end **data lineage** captured through a UDF call attached to every
  intermediate temp table.

> The original procedure was built for a real internal Customer-360 use case.
> This repository extracts the SQL techniques into a generic version safe for
> a public portfolio: all project IDs, dataset names, table names, business
> units and personal identifiers have been removed.

## Architecture

![Architecture](docs/architecture.png)

## Advanced BigQuery / Standard SQL techniques on display

| Category | Technique | Where to look |
| --- | --- | --- |
| Dynamic SQL | `EXECUTE IMMEDIATE` with concatenated project parameters | Every `CREATE TEMP TABLE` block |
| Deduplication | `QUALIFY ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) = 1` | `tmp_leads`, `tmp_customers`, `tmp_reseller_*`, etc. |
| Top-1 per group with rich payload | `ARRAY_AGG(STRUCT(...) ORDER BY ... LIMIT 1)[OFFSET(0)].*` | `tmp_union_leads_customers`, `tmp_ecom_dedup` |
| Cascading enrichment | Nested `CASE WHEN a.x IS NULL THEN COALESCE(b.x, c.x) ELSE a.x END` | `tmp_enrichment_step_1`, `tmp_enrichment_reseller`, `tmp_enrichment_marketplace_loyalty` |
| Array + `UNNEST` + `STRING_AGG(DISTINCT)` | Deduplicated aggregation of phones from multiple raw fields | `tmp_ecom_consumer`, `tmp_reseller_*` |
| Set-based union then group | `UNION ALL` inside a CTE followed by `GROUP BY` | `tmp_union_leads_customers` |
| Regex validation | `REGEXP_CONTAINS(...) / REGEXP_REPLACE(x, r'[^0-9]', '')` for CPF/CNPJ and phones (strip Brazilian country code `55`) | `tmp_leads`, `tmp_ecom_consumer` |
| Padding / normalization | `LPAD(REGEXP_REPLACE(cep, '[^0-9]', ''), 8, '0')` | Address CTEs |
| Diacritics removal | `UPPER(REGEXP_REPLACE(NORMALIZE(x, NFD), r'[^a-zA-Z0-9]', ''))` for accent-insensitive joins | `tmp_geo_identifier`, `tmp_phonebook_treatments` |
| Safe casting | `SAFE.DATE(year, month, day)` and `SAFE_OFFSET(...)` | `tmp_marketplace`, `tmp_phonebook_treatments` |
| Array slicing | `SPLIT` + `ARRAY_SLICE` to separate primary / secondary / other phones | `tmp_phonebook_treatments` |
| Idempotent upsert | `MERGE INTO tgt USING src ON ... WHEN MATCHED THEN UPDATE ... WHEN NOT MATCHED THEN INSERT` | Final block |
| Error handling | `BEGIN ... EXCEPTION WHEN ERROR THEN CALL log(); RAISE USING MESSAGE = @@error.message` | Outer `BEGIN` |
| System variables | `@@row_count`, `@@error.message` for execution auditing | Final logging call |
| Data lineage as first-class | Custom UDF `fn.fn_data_lineage(...)` propagated through every temp table | All CTEs |
| Clustering hints | `CREATE TEMP TABLE ... CLUSTER BY email, cpf` for downstream JOIN pruning | `tmp_public_business_registry`, `tmp_ecom_consumer`, `tmp_reseller_bot` |

## Repository layout

```
bigquery-unified-customer-record/
├── README.md
├── docs/
│   ├── architecture.mmd
│   └── architecture.png
└── sql/
    ├── prc_load_tb_unified_customer_record.sql   # main procedure
    └── helpers/
        ├── fn_check_document.sql                 # UDF: CPF/CNPJ validator
        ├── fn_data_lineage.sql                   # UDF: lineage propagation
        ├── prc_get_params.sql                    # config loader
        └── prc_log_exec.sql                      # execution log
```

## Execution flow (14 CTE steps → MERGE)

1. `tmp_leads` — cleans & deduplicates lead sign-ups (regex CPF/CNPJ, phone country-code strip, address prioritization).
2. `tmp_customers_document_treated` + `tmp_customers` — normalizes customer document type (CPF vs CNPJ) via a custom UDF returning a `STRUCT`.
3. `tmp_partner_st_document_treated` + `tmp_partner_st` — extracts sell-through partners for `BRAND_X`.
4. `tmp_union_leads_customers` — unifies leads + customers, picking the best address via `ARRAY_AGG(STRUCT ORDER BY ... LIMIT 1)[OFFSET(0)].*`.
5. `tmp_inner_customers_partner` + `tmp_union_customers_partner` — enriches with partner channel data.
6. `tmp_public_business_registry` — pulls CNPJ enrichment (national business registry).
7. `tmp_ecom_consumer` — deduplicated ecommerce consumer.
8. `tmp_enrichment_step_1` — cascading `CASE WHEN ... COALESCE` merges the three sources above.
9. `tmp_reseller_eud` + `tmp_reseller_bot` — reseller sources with phone aggregation from three raw columns.
10. `tmp_enrichment_reseller` — merges reseller sources with the previous enrichment output.
11. `tmp_marketplace_phone` + `tmp_marketplace` — marketplace source with safe date construction.
12. `tmp_loyalty` — loyalty program members joined with a master identity table.
13. `tmp_enrichment_marketplace_loyalty` — merges marketplace + loyalty.
14. `tmp_ecom_customers` + `tmp_enrichment_ecom` + `tmp_ecom_dedup` — final ecommerce enrichment layer + dedup.
15. `tmp_phonebook_treatments` — final address / phone / state normalization (accent-insensitive, region-name → abbreviation).
16. `tmp_geo_identifier` — joins normalized city/neighborhood/state against a geo master.
17. `tmp_phonebook_final_tels` + `tmp_phonebook_final` + `tmp_unified_record` — final structure with composite unique key `email|cpf|cnpj`.
18. `MERGE` into the target table (idempotent upsert).

## Invocation

```sql
CALL `<PROJECT>.sp.prc_load_tb_unified_customer_record`(
  "<PRJ_RAW>",
  "<PRJ_RAW_CUSTOM>",
  "<PRJ_TRUSTED>",
  "<PRJ_REFINED>",
  "<PRJ_SENSITIVE_RAW>",
  "<PRJ_SENSITIVE_TRUSTED>",
  "<PRJ_SENSITIVE_REFINED>"
);
```

## Notes on generalization

- All source table names are placeholders reflecting the *kind* of source, not
  any real system: `tb_leads`, `tb_customers`, `tb_marketplace_*`,
  `tb_loyalty_participants`, `tb_public_business_registry`, `tb_reseller_*`,
  `tb_geo_identifier`, `tb_ecom_*`.
- The three medallion zones (`raw`, `trusted`, `refined`, plus their
  `sensitive-*` counterparts) are common naming and kept for realism.
- Brazilian CPF / CNPJ regex and Brazilian state normalization are kept
  because they showcase realistic data-quality challenges — replace them with
  your local IDs / regions as needed.
- No real personal data, project IDs, or business unit names appear anywhere.

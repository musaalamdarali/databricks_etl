-- Governance: protect customer personal data (PII).
-- Run after the first Gold run (gold.dim_customers must exist). Safe to re-run.
-- Local:  python databricks/run_sql.py databricks/sql/governance.sql
--
-- 1. Column masks on gold.dim_customers: name, email and phone are shown in full only to members
--    of the account group `pii_readers`; everyone else sees a masked value. The pipeline is not
--    affected: it writes these columns, it does not read them back.
-- 2. Tags on every PII column, so they can be found in Catalog Explorer and in information_schema.
-- Analysts should be granted the gold schema only; Bronze and Silver hold the raw values.

USE CATALOG workspace;

CREATE SCHEMA IF NOT EXISTS governance;

CREATE OR REPLACE FUNCTION governance.mask_name(v STRING) RETURN
  CASE WHEN is_account_group_member('pii_readers') THEN v
       ELSE concat(left(v, 1), '***') END;

CREATE OR REPLACE FUNCTION governance.mask_email(v STRING) RETURN
  CASE WHEN is_account_group_member('pii_readers') THEN v
       ELSE concat(left(v, 1), '***@', substring_index(v, '@', -1)) END;

CREATE OR REPLACE FUNCTION governance.mask_phone(v STRING) RETURN
  CASE WHEN is_account_group_member('pii_readers') THEN v
       ELSE concat('******', right(v, 4)) END;

ALTER TABLE gold.dim_customers ALTER COLUMN full_name SET MASK governance.mask_name;
ALTER TABLE gold.dim_customers ALTER COLUMN email SET MASK governance.mask_email;
ALTER TABLE gold.dim_customers ALTER COLUMN phone SET MASK governance.mask_phone;

ALTER TABLE gold.dim_customers ALTER COLUMN full_name SET TAGS ('pii' = 'name');
ALTER TABLE gold.dim_customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE gold.dim_customers ALTER COLUMN phone SET TAGS ('pii' = 'phone');
ALTER TABLE gold.dim_customers ALTER COLUMN pincode SET TAGS ('pii' = 'location');
ALTER TABLE silver.customers ALTER COLUMN full_name SET TAGS ('pii' = 'name');
ALTER TABLE silver.customers ALTER COLUMN email SET TAGS ('pii' = 'email');
ALTER TABLE silver.customers ALTER COLUMN phone SET TAGS ('pii' = 'phone');
ALTER TABLE silver.customer_addresses ALTER COLUMN pincode SET TAGS ('pii' = 'location');
ALTER TABLE silver.customer_addresses_history ALTER COLUMN pincode SET TAGS ('pii' = 'location');

SELECT customer_id, full_name, email, phone, city FROM gold.dim_customers ORDER BY customer_id LIMIT 3;

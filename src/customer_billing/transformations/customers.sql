-- Customer master data landed from the CRM export.

CREATE OR REFRESH STREAMING TABLE bronze.customers_raw (
  CONSTRAINT dq_bronze_customers_raw_customer_id_nn EXPECT (customer_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_bronze_customers_raw_no_rescued EXPECT (_rescued_data IS NULL)  -- dq-agent
)
COMMENT 'Raw customer records landed from CRM'
AS SELECT *, current_timestamp() AS _ingest_ts
FROM STREAM read_files('${landing_root}/customers/', format => 'parquet', rescuedDataColumn => '_rescued_data');

CREATE OR REFRESH MATERIALIZED VIEW silver.dim_customer (
  CONSTRAINT dq_silver_dim_customer_customer_id_nn EXPECT (customer_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_country_code_iso EXPECT (country_code IS NULL OR country_code RLIKE '^[A-Z]{2,3}$'),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_lat_range EXPECT (lat IS NULL OR lat BETWEEN -90 AND 90),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_lon_range EXPECT (lon IS NULL OR lon BETWEEN -180 AND 180),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_attributes_json_json EXPECT (attributes_json IS NULL OR try_parse_json(attributes_json) IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_first_name_trimmed EXPECT (first_name IS NULL OR first_name = trim(first_name)),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_attributes_json_trimmed EXPECT (attributes_json IS NULL OR attributes_json = trim(attributes_json)),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_updated_after_created EXPECT (updated_at IS NULL OR created_at IS NULL OR updated_at >= created_at),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_region_country_mapping EXPECT (COALESCE((region = CASE WHEN country_code IN ('US', 'CA', 'MX') THEN 'NA' WHEN country_code IN ('GB', 'DE', 'FR', 'ES', 'IT', 'NL') THEN 'EMEA' WHEN country_code IN ('IN', 'JP', 'AU', 'SG') THEN 'APAC' WHEN country_code = 'BR' THEN 'OTHER' END), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_dim_customer_profile_url_contains_customer_id EXPECT (COALESCE((profile_url = 'see crm' OR profile_url LIKE concat('%', customer_id)), FALSE))  -- dq-agent
)
COMMENT 'Current version of each customer'
AS SELECT
  customer_id, first_name, last_name, email, phone, street_address, city, postal_code, country_code,
  CASE
    WHEN country_code IN ('US', 'CA', 'MX') THEN 'NA'
    WHEN country_code IN ('GB', 'DE', 'FR', 'ES', 'IT', 'NL') THEN 'EMEA'
    WHEN country_code IN ('IN', 'JP', 'SG', 'AU') THEN 'APAC'
    ELSE 'OTHER'
  END AS region,
  lat, lon, tax_id, loyalty_tier, is_active, marketing_opt_in, profile_url, attributes_json, row_hash,
  created_at, updated_at
FROM (
  SELECT *, row_number() OVER (PARTITION BY customer_id ORDER BY updated_at DESC) AS _rn
  FROM bronze.customers_raw
)
WHERE _rn = 1;

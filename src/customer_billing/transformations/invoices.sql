-- Invoice change feed from the billing system, applied as SCD type 1.

CREATE OR REFRESH STREAMING TABLE bronze.invoices_raw (
  CONSTRAINT dq_bronze_invoices_raw_invoice_id_nn EXPECT (invoice_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_bronze_invoices_raw_invoice_no_nn EXPECT (invoice_no IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_bronze_invoices_raw_customer_id_nn EXPECT (customer_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_bronze_invoices_raw_order_id_nn EXPECT (order_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_bronze_invoices_raw_no_rescued EXPECT (_rescued_data IS NULL)  -- dq-agent
)
COMMENT 'Raw invoice change feed from billing'
AS SELECT * FROM STREAM read_files('${landing_root}/invoices/', format => 'parquet', rescuedDataColumn => '_rescued_data');

CREATE OR REFRESH STREAMING TABLE silver.invoices (
  CONSTRAINT dq_silver_invoices_invoice_id_nn EXPECT (invoice_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_invoices_invoice_no_nn EXPECT (invoice_no IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_invoices_customer_id_nn EXPECT (customer_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_invoices_order_id_nn EXPECT (order_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_invoices_subtotal_non_negative EXPECT (subtotal IS NULL OR subtotal >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_tax_non_negative EXPECT (tax IS NULL OR tax >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_discount_non_negative EXPECT (discount IS NULL OR discount >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_shipping_non_negative EXPECT (shipping IS NULL OR shipping >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_total_non_negative EXPECT (total IS NULL OR total >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_unit_price_non_negative EXPECT (unit_price IS NULL OR unit_price >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_quantity_non_negative EXPECT (quantity IS NULL OR quantity >= 0),  -- dq-agent
  CONSTRAINT dq_silver_invoices_tax_rate_pct_range EXPECT (tax_rate_pct IS NULL OR tax_rate_pct BETWEEN 0 AND 100),  -- dq-agent
  CONSTRAINT dq_silver_invoices_currency_iso EXPECT (currency IS NULL OR currency RLIKE '^[A-Z]{3}$'),  -- dq-agent
  CONSTRAINT dq_silver_invoices_invoice_date_not_future EXPECT (invoice_date IS NULL OR invoice_date <= current_timestamp() + INTERVAL 1 DAY),  -- dq-agent
  CONSTRAINT dq_silver_invoices_service_start_date_not_future EXPECT (service_start_date IS NULL OR service_start_date <= current_timestamp() + INTERVAL 1 DAY),  -- dq-agent
  CONSTRAINT dq_silver_invoices_line_items_json_json EXPECT (line_items_json IS NULL OR try_parse_json(line_items_json) IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_invoices_service_end_date_after_service_start_date EXPECT (service_end_date IS NULL OR service_start_date IS NULL OR service_end_date >= service_start_date),  -- dq-agent
  CONSTRAINT dq_silver_invoices_total_sums EXPECT (abs(total - (subtotal + tax - discount + shipping)) <= 0.01),  -- dq-agent
  CONSTRAINT dq_silver_invoices_due_date_after_invoice_date EXPECT (COALESCE((due_date >= invoice_date), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_invoices_invoice_date_after_service_start EXPECT (COALESCE((invoice_date >= service_start_date), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_invoices_tax_calculation_consistent EXPECT (COALESCE((abs(cast(tax as double) - (cast(subtotal as double) * tax_rate_pct / 100.0)) <= 0.05), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_invoices_discount_limit EXPECT (COALESCE((discount <= subtotal), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_invoices_quantity_matches_json_lines EXPECT (COALESCE((quantity = cast(get_json_object(line_items_json, '$.lines') as int)), FALSE))  -- dq-agent
)
COMMENT 'Current version of each invoice';

CREATE FLOW invoices_cdc AS AUTO CDC INTO silver.invoices
FROM STREAM(bronze.invoices_raw)
KEYS (invoice_id)
SEQUENCE BY version_seq
COLUMNS * EXCEPT (_rescued_data)
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE silver.shipments (
  CONSTRAINT dq_silver_shipments_shipment_id_nn EXPECT (shipment_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_shipments_order_id_nn EXPECT (order_id IS NOT NULL),  -- dq-agent
  CONSTRAINT dq_silver_shipments_package_count_non_negative EXPECT (package_count IS NULL OR package_count >= 0),  -- dq-agent
  CONSTRAINT dq_silver_shipments_shipped_at_not_future EXPECT (shipped_at IS NULL OR shipped_at <= current_timestamp() + INTERVAL 1 DAY),  -- dq-agent
  CONSTRAINT dq_silver_shipments_delivered_at_not_future EXPECT (delivered_at IS NULL OR delivered_at <= current_timestamp() + INTERVAL 1 DAY),  -- dq-agent
  CONSTRAINT dq_silver_shipments_delivered_after_shipped EXPECT (COALESCE((delivered_at IS NULL OR delivered_at >= shipped_at), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_shipments_tracking_url_format EXPECT (COALESCE((tracking_url = concat('https://track.example.com/', shipment_id)), FALSE)),  -- dq-agent
  CONSTRAINT dq_silver_shipments_delivery_status_delivered_at_consistency EXPECT (COALESCE(((delivery_status = 'DELIVERED' AND delivered_at IS NOT NULL) OR (delivery_status = 'IN_TRANSIT' AND delivered_at IS NULL) OR (delivery_status NOT IN ('DELIVERED', 'IN_TRANSIT'))), FALSE))  -- dq-agent
)
COMMENT 'Shipment events per order'
AS SELECT
  shipment_id, order_id, carrier_code, tracking_url, shipped_at, delivered_at,
  weight_kg, package_count, delivery_status, signature_required
FROM STREAM read_files('${landing_root}/shipments/', format => 'parquet');

CREATE OR REFRESH MATERIALIZED VIEW gold.customer_ltv (
  CONSTRAINT dq_gold_customer_ltv_lifetime_value_non_negative EXPECT (lifetime_value IS NULL OR lifetime_value >= 0),  -- dq-agent
  CONSTRAINT dq_gold_customer_ltv_invoice_count_non_negative EXPECT (invoice_count IS NULL OR invoice_count >= 0),  -- dq-agent
  CONSTRAINT dq_gold_customer_ltv_last_invoice_date_not_future EXPECT (last_invoice_date IS NULL OR last_invoice_date <= current_timestamp() + INTERVAL 1 DAY),  -- dq-agent
  CONSTRAINT dq_gold_customer_ltv_last_invoice_date_min_floor EXPECT (last_invoice_date IS NULL OR last_invoice_date >= '2026-01-01'),  -- dq-agent
  CONSTRAINT dq_gold_customer_ltv_customer_active_billing_consistency EXPECT (COALESCE((invoice_count IS NULL OR lifetime_value IS NULL OR (invoice_count > 0 AND lifetime_value > 0) OR (invoice_count = 0 AND lifetime_value = 0)), FALSE)),  -- dq-agent
  CONSTRAINT dq_gold_customer_ltv_lifetime_value_per_invoice_minimum EXPECT (COALESCE((invoice_count IS NULL OR lifetime_value IS NULL OR lifetime_value >= invoice_count), FALSE)),  -- dq-agent
  CONSTRAINT dq_gold_customer_ltv_invoice_date_presence_consistency EXPECT (COALESCE((invoice_count IS NULL OR (invoice_count > 0 AND last_invoice_date IS NOT NULL) OR (invoice_count = 0 AND last_invoice_date IS NULL)), FALSE))  -- dq-agent
)
COMMENT 'Lifetime billed value per customer'
AS SELECT
  i.customer_id,
  SUM(i.total) AS lifetime_value,
  COUNT(*) AS invoice_count,
  MAX(i.invoice_date) AS last_invoice_date
FROM silver.invoices i
LEFT JOIN silver.dim_customer c ON i.customer_id = c.customer_id
GROUP BY i.customer_id;

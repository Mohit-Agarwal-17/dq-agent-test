-- Paid revenue per month. Two temporary views feed the published table; temporary views are pipeline-internal
-- and are not published to the catalog.
CREATE TEMPORARY VIEW paid_invoices AS
SELECT invoice_id, customer_id, invoice_date, total
FROM silver.invoices
WHERE payment_status = 'PAID';

CREATE TEMPORARY VIEW paid_invoices_by_month AS
SELECT date_trunc('MONTH', invoice_date) AS revenue_month, customer_id, total
FROM paid_invoices;

CREATE OR REFRESH MATERIALIZED VIEW gold.monthly_revenue (
  CONSTRAINT dq_gold_monthly_revenue_revenue_non_negative EXPECT (revenue IS NULL OR revenue >= 0),  -- dq-agent
  CONSTRAINT dq_gold_monthly_revenue_paying_customers_non_negative EXPECT (paying_customers IS NULL OR paying_customers >= 0),  -- dq-agent
  CONSTRAINT dq_gold_monthly_revenue_revenue_and_paying_customers_consistency EXPECT (COALESCE(((paying_customers IS NULL OR revenue IS NULL) OR ((paying_customers > 0 AND revenue > 0) OR (paying_customers = 0 AND revenue = 0))), FALSE)),  -- dq-agent
  CONSTRAINT dq_gold_monthly_revenue_average_revenue_per_customer_min EXPECT (COALESCE((paying_customers IS NULL OR revenue IS NULL OR paying_customers = 0 OR (revenue / paying_customers) >= 1.0), FALSE))  -- dq-agent
)
COMMENT 'Paid revenue per month'
AS SELECT revenue_month, SUM(total) AS revenue, COUNT(DISTINCT customer_id) AS paying_customers
FROM paid_invoices_by_month
GROUP BY revenue_month;

-- =====================================================================================
-- Banking platform - Post-run data validation (quality gate)
-- Runs as job task "post_run_validation" after the MVs are refreshed.
-- assert_true() raises an error when a check fails -> task fails -> job FAILS -> failure email.
-- =====================================================================================

USE CATALOG catalog_rahul1;
USE SCHEMA analytics;

-- Check 1: Silver transactions must not be empty
SELECT assert_true(COUNT(*) > 0, 'silver_transactions is empty') AS chk_silver_not_empty
FROM silver_transactions;

-- Check 2: transaction_id must be unique in Silver
SELECT assert_true(COUNT(*) = COUNT(DISTINCT transaction_id), 'duplicate transaction_id in silver_transactions') AS chk_unique_txn
FROM silver_transactions;

-- Check 3: no non-positive amounts in Silver
SELECT assert_true(COUNT(*) = 0, 'non-positive amount found in silver_transactions') AS chk_positive_amount
FROM silver_transactions WHERE amount <= 0 OR amount IS NULL;

-- Check 4: Gold customer summary reconciles 1:1 with Silver customers
SELECT assert_true(
  (SELECT COUNT(*) FROM gold_customer_summary) = (SELECT COUNT(*) FROM silver_customers),
  'gold_customer_summary does not reconcile with silver_customers') AS chk_gold_reconciliation;

-- Check 5: reject rate must stay below 10% of Bronze transactions
SELECT assert_true(
  (SELECT COUNT(*) FROM silver_transaction_rejects) / (SELECT COUNT(*) FROM bronze_transactions) < 0.10,
  'transaction reject rate is 10% or higher') AS chk_reject_rate;

-- Check 6: materialized views are populated
SELECT assert_true(
  (SELECT COUNT(*) FROM mv_customer_segment_kpis) > 0 AND (SELECT COUNT(*) FROM mv_monthly_transaction_trends) > 0,
  'materialized views are empty') AS chk_mvs_populated;

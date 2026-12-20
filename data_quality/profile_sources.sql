-- Banking & Credit Risk Data Platform
-- Read-only Data Profiling and initial Data Quality checks.
-- Run with psql; raw source tables remain unchanged.
\set ON_ERROR_STOP on
\pset pager off
\pset null '(NULL)'
BEGIN READ ONLY;

\echo === 1. KEYS AND COMPLETENESS ===
WITH keys AS (
    SELECT 'accounts' AS source_table, acct_id AS id FROM raw_core_banking.accounts
    UNION ALL SELECT 'transactions', tran_id FROM raw_core_banking.transactions
    UNION ALL SELECT 'account_mapping', cust_acct_mapping_id FROM raw_core_banking.account_mapping
    UNION ALL SELECT 'individuals', "partyId" FROM raw_core_banking.individuals
    UNION ALL SELECT 'organizations', "partyId" FROM raw_core_banking.organizations
    UNION ALL SELECT 'credit_applications', application_id FROM raw_credit.credit_applications
    UNION ALL SELECT 'loans', loan_id FROM raw_credit.loans
    UNION ALL SELECT 'repayments', installment_id FROM raw_credit.repayments
)
SELECT source_table, count(*) AS total_rows,
       count(DISTINCT NULLIF(btrim(id), '')) AS unique_ids,
       count(*) FILTER (WHERE NULLIF(btrim(id), '') IS NULL) AS missing_ids,
       count(NULLIF(btrim(id), '')) - count(DISTINCT NULLIF(btrim(id), '')) AS duplicate_ids
FROM keys
GROUP BY source_table
ORDER BY source_table;

\echo === 2. REFERENTIAL INTEGRITY ===
WITH customers AS (
    SELECT "partyId" AS cust_id FROM raw_core_banking.individuals
    UNION SELECT "partyId" AS cust_id FROM raw_core_banking.organizations
)
SELECT '01. Transaction origin not found' AS quality_check, count(*) AS violations
FROM raw_core_banking.transactions t
WHERE NOT EXISTS (SELECT 1 FROM raw_core_banking.accounts a WHERE a.acct_id = t.orig_acct)
UNION ALL
SELECT '02. Transaction beneficiary not found', count(*)
FROM raw_core_banking.transactions t
WHERE NOT EXISTS (SELECT 1 FROM raw_core_banking.accounts a WHERE a.acct_id = t.bene_acct)
UNION ALL
SELECT '03. Mapping account not found', count(*)
FROM raw_core_banking.account_mapping m
WHERE NOT EXISTS (SELECT 1 FROM raw_core_banking.accounts a WHERE a.acct_id = m.acct_id)
UNION ALL
SELECT '04. Mapping customer not found', count(*)
FROM raw_core_banking.account_mapping m
WHERE NOT EXISTS (SELECT 1 FROM customers c WHERE c.cust_id = m.cust_id)
UNION ALL
SELECT '05. Application customer-account pair not found', count(*)
FROM raw_credit.credit_applications a
WHERE NOT EXISTS (
    SELECT 1 FROM raw_core_banking.account_mapping m
    WHERE m.cust_id = a.cust_id AND m.acct_id = a.acct_id
)
UNION ALL
SELECT '06. Loan without matching approved application', count(*)
FROM raw_credit.loans l
WHERE NOT EXISTS (
    SELECT 1 FROM raw_credit.credit_applications a
    WHERE a.application_id = l.application_id AND a.decision = 'APPROVED'
      AND a.cust_id = l.cust_id AND a.acct_id = l.acct_id
)
UNION ALL
SELECT '07. Approved application without loan', count(*)
FROM raw_credit.credit_applications a
WHERE a.decision = 'APPROVED' AND NOT EXISTS (
    SELECT 1 FROM raw_credit.loans l WHERE l.application_id = a.application_id
)
UNION ALL
SELECT '08. Repayment without matching loan', count(*)
FROM raw_credit.repayments r
WHERE NOT EXISTS (SELECT 1 FROM raw_credit.loans l WHERE l.loan_id = r.loan_id)
ORDER BY quality_check;

\echo === 3. FORMATS AND BUSINESS RULES ===
-- pg_input_is_valid() checks whether a TEXT value can be converted to a type.
-- CASE guards all numeric comparisons against invalid input.
SELECT '01. Invalid / missing / non-positive transaction amount' AS quality_check, count(*) AS violations
FROM raw_core_banking.transactions
WHERE CASE WHEN pg_input_is_valid(base_amt, 'numeric')
           THEN base_amt::numeric <= 0 OR base_amt::numeric::text IN ('NaN','Infinity','-Infinity')
           ELSE true END
UNION ALL
SELECT '02. Invalid / missing transaction timestamp', count(*)
FROM raw_core_banking.transactions
WHERE pg_input_is_valid(tran_timestamp, 'timestamp with time zone') IS NOT TRUE
UNION ALL
SELECT '03. Invalid / missing SAR boolean', count(*)
FROM raw_core_banking.transactions
WHERE lower(btrim(is_sar)) NOT IN ('true', 'false') OR is_sar IS NULL
UNION ALL
SELECT '04. Missing or invalid account currency format', count(*)
FROM raw_core_banking.accounts
WHERE acct_rptng_crncy IS NULL OR acct_rptng_crncy !~ '^[A-Z]{3}$'
UNION ALL
SELECT '05. Invalid application decision', count(*)
FROM raw_credit.credit_applications
WHERE decision IS NULL OR decision NOT IN ('APPROVED', 'REJECTED', 'PENDING')
UNION ALL
SELECT '06. Invalid / missing loan principal', count(*)
FROM raw_credit.loans
WHERE CASE WHEN pg_input_is_valid(principal, 'numeric')
           THEN principal::numeric <= 0 OR principal::numeric::text IN ('NaN','Infinity','-Infinity')
           ELSE true END
UNION ALL
SELECT '07. Invalid / missing installment amounts', count(*)
FROM raw_credit.repayments
WHERE CASE WHEN pg_input_is_valid(scheduled_amount, 'numeric')
             AND pg_input_is_valid(scheduled_principal, 'numeric')
             AND pg_input_is_valid(scheduled_interest, 'numeric')
             AND pg_input_is_valid(paid_amount, 'numeric')
           THEN scheduled_amount::numeric <= 0
             OR scheduled_principal::numeric < 0 OR scheduled_interest::numeric < 0
             OR paid_amount::numeric < 0 OR paid_amount::numeric > scheduled_amount::numeric
             OR scheduled_amount::numeric <> scheduled_principal::numeric + scheduled_interest::numeric
             OR scheduled_amount::numeric::text IN ('NaN','Infinity','-Infinity')
             OR paid_amount::numeric::text IN ('NaN','Infinity','-Infinity')
           ELSE true END
UNION ALL
SELECT '08. Invalid installment status', count(*)
FROM raw_credit.repayments
WHERE payment_status IS NULL OR payment_status NOT IN
    ('PAID_ON_TIME','PAID_LATE','PARTIAL','UNPAID','OVERDUE','NOT_DUE')
UNION ALL
SELECT '09. Missing or invalid installment due/snapshot dates', count(*)
FROM raw_credit.repayments
WHERE pg_input_is_valid(due_date, 'date') IS NOT TRUE
   OR pg_input_is_valid(snapshot_date, 'date') IS NOT TRUE
UNION ALL
SELECT '10. Payment with invalid or future payment date', count(*)
FROM raw_credit.repayments
WHERE CASE WHEN paid_date IS NULL OR btrim(paid_date) = '' THEN false
           WHEN pg_input_is_valid(paid_date, 'date') AND pg_input_is_valid(snapshot_date, 'date')
           THEN paid_date::date > snapshot_date::date
           ELSE true END
UNION ALL
SELECT '11. Paid amount/date inconsistent', count(*)
FROM raw_credit.repayments
WHERE CASE WHEN pg_input_is_valid(paid_amount, 'numeric')
           THEN (paid_amount::numeric > 0 AND NULLIF(btrim(paid_date),'') IS NULL)
             OR (paid_amount::numeric = 0 AND NULLIF(btrim(paid_date),'') IS NOT NULL)
           ELSE true END
ORDER BY quality_check;

\echo === 4. BUSINESS DISTRIBUTIONS ===
SELECT acct_rptng_crncy AS account_currency, count(*) AS accounts
FROM raw_core_banking.accounts GROUP BY 1 ORDER BY 2 DESC;

SELECT tx_type, lower(is_sar) AS is_sar, count(*) AS transactions
FROM raw_core_banking.transactions GROUP BY 1,2 ORDER BY 3 DESC;

SELECT currency, product_type, count(*) AS loans
FROM raw_credit.loans GROUP BY 1,2 ORDER BY 3 DESC;

SELECT payment_status, count(*) AS installments,
       count(*) FILTER (WHERE NULLIF(btrim(paid_date),'') IS NULL) AS missing_payment_dates
FROM raw_credit.repayments GROUP BY 1 ORDER BY 2 DESC;

COMMIT;
\echo === END OF PROFILE: RAW DATA UNCHANGED ===

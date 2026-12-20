CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS etl_audit;
CREATE TABLE IF NOT EXISTS staging.customers (
  cust_id text PRIMARY KEY, customer_type text NOT NULL CHECK(customer_type IN ('INDIVIDUAL','ORGANIZATION')), country text
);
CREATE TABLE IF NOT EXISTS staging.accounts (
  acct_id text PRIMARY KEY, account_type text, account_status text, currency text NOT NULL,
  initial_deposit numeric, bank_id text, branch_id text
);
CREATE TABLE IF NOT EXISTS staging.account_mapping (
  mapping_id text PRIMARY KEY, cust_id text NOT NULL REFERENCES staging.customers,
  acct_id text NOT NULL REFERENCES staging.accounts, account_role text
);
CREATE TABLE IF NOT EXISTS staging.transactions (
  tran_id text PRIMARY KEY, orig_acct text NOT NULL REFERENCES staging.accounts,
  bene_acct text NOT NULL REFERENCES staging.accounts, tx_type text NOT NULL,
  amount numeric NOT NULL CHECK(amount > 0), currency text NOT NULL,
  transaction_ts timestamptz NOT NULL, is_sar boolean NOT NULL, alert_id text
);
CREATE TABLE IF NOT EXISTS staging.credit_applications (
  application_id text PRIMARY KEY, cust_id text NOT NULL REFERENCES staging.customers,
  acct_id text NOT NULL REFERENCES staging.accounts, product_type text NOT NULL,
  application_date date NOT NULL, requested_amount numeric NOT NULL CHECK(requested_amount > 0),
  currency text NOT NULL, requested_term_months integer NOT NULL CHECK(requested_term_months > 0),
  decision text NOT NULL CHECK(decision IN ('APPROVED','REJECTED','PENDING')),
  decision_date date, snapshot_date date NOT NULL
);
CREATE TABLE IF NOT EXISTS staging.loans (
  loan_id text PRIMARY KEY, application_id text NOT NULL UNIQUE REFERENCES staging.credit_applications,
  cust_id text NOT NULL REFERENCES staging.customers, acct_id text NOT NULL REFERENCES staging.accounts,
  product_type text NOT NULL, disbursement_date date NOT NULL, principal numeric NOT NULL CHECK(principal > 0),
  currency text NOT NULL, annual_interest_rate_pct numeric NOT NULL CHECK(annual_interest_rate_pct >= 0),
  term_months integer NOT NULL CHECK(term_months > 0), scheduled_monthly_payment numeric NOT NULL,
  snapshot_date date NOT NULL
);
CREATE TABLE IF NOT EXISTS staging.repayments (
  installment_id text PRIMARY KEY, loan_id text NOT NULL REFERENCES staging.loans,
  installment_number integer NOT NULL CHECK(installment_number > 0), due_date date NOT NULL,
  scheduled_amount numeric NOT NULL CHECK(scheduled_amount > 0),
  scheduled_principal numeric NOT NULL CHECK(scheduled_principal >= 0),
  scheduled_interest numeric NOT NULL CHECK(scheduled_interest >= 0),
  paid_amount numeric NOT NULL CHECK(paid_amount >= 0 AND paid_amount <= scheduled_amount),
  paid_date date, currency text NOT NULL, payment_status text NOT NULL,
  snapshot_date date NOT NULL, UNIQUE(loan_id, installment_number),
  CHECK(scheduled_amount = scheduled_principal + scheduled_interest),
  CHECK(paid_date IS NULL OR paid_date <= snapshot_date)
);
CREATE TABLE IF NOT EXISTS etl_audit.runs (
  run_id text PRIMARY KEY, executed_at timestamptz NOT NULL DEFAULT now(),
  source_rows bigint NOT NULL, loaded_rows bigint NOT NULL, rejected_rows bigint NOT NULL,
  CHECK(source_rows = loaded_rows + rejected_rows)
);
CREATE TABLE IF NOT EXISTS etl_audit.rejected_records (
  run_id text NOT NULL REFERENCES etl_audit.runs, source_table text NOT NULL,
  source_key text, reason text NOT NULL, record jsonb NOT NULL
);

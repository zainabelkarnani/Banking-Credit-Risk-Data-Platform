"""Banking ETL: Airflow 3.4, PostgreSQL and Python.
Reuses the project's validated ETL transformations. No Docker socket or passwords in code.
Manual batch, fail closed on rejected records, atomic staging refresh.
"""
import csv
import io
import json
import re
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from contextlib import closing

from airflow.sdk import dag, task, get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONNECTION_ID = "banking_postgres"
EXPECTED = {"customers":1446,"accounts":1446,"account_mapping":1446,
            "transactions":121457,"credit_applications":500,"loans":397,"repayments":18840}

# Explicit projection: names, SSNs, addresses and phone numbers never leave raw.
SOURCES = {
    "individuals": ('raw_core_banking.individuals', '"partyId" AS cust_id, "countryofResidency" AS country'),
    "organizations": ('raw_core_banking.organizations', '"partyId" AS cust_id, "countryOfResidency" AS country'),
    "accounts": ('raw_core_banking.accounts', 'acct_id, type, acct_stat, acct_rptng_crncy, initial_deposit, bank_id, branch_id'),
    "account_mapping": ('raw_core_banking.account_mapping', 'cust_acct_mapping_id, cust_id, acct_id, cust_acct_role'),
    "transactions": ('raw_core_banking.transactions', 'tran_id, orig_acct, bene_acct, tx_type, base_amt, tran_timestamp, is_sar, alert_id'),
    "credit_applications": ('raw_credit.credit_applications', 'application_id, cust_id, acct_id, product_type, application_date, requested_amount, currency, requested_term_months, decision, decision_date, snapshot_date'),
    "loans": ('raw_credit.loans', 'loan_id, application_id, cust_id, acct_id, product_type, disbursement_date, principal, currency, annual_interest_rate_pct, term_months, scheduled_monthly_payment, snapshot_date'),
    "repayments": ('raw_credit.repayments', 'installment_id, loan_id, installment_number, due_date, scheduled_amount, scheduled_principal, scheduled_interest, paid_amount, paid_date, currency, payment_status, snapshot_date'),
}
COLUMNS = {
    "customers": "cust_id customer_type country",
    "accounts": "acct_id account_type account_status currency initial_deposit bank_id branch_id",
    "account_mapping": "mapping_id cust_id acct_id account_role",
    "transactions": "tran_id orig_acct bene_acct tx_type amount currency transaction_ts is_sar alert_id",
    "credit_applications": "application_id cust_id acct_id product_type application_date requested_amount currency requested_term_months decision decision_date snapshot_date",
    "loans": "loan_id application_id cust_id acct_id product_type disbursement_date principal currency annual_interest_rate_pct term_months scheduled_monthly_payment snapshot_date",
    "repayments": "installment_id loan_id installment_number due_date scheduled_amount scheduled_principal scheduled_interest paid_amount paid_date currency payment_status snapshot_date",
}
PRODUCTS = {"PERSONAL", "AUTO", "MORTGAGE"}
STATUSES = {"NOT_DUE", "PAID_ON_TIME", "PAID_LATE", "OVERDUE", "PARTIAL", "UNPAID"}
KEYS = dict(individuals="cust_id", organizations="cust_id", accounts="acct_id",
            account_mapping="cust_acct_mapping_id", transactions="tran_id",
            credit_applications="application_id", loans="loan_id", repayments="installment_id")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def optional(value):
    return value.strip() if value and value.strip() else None


def key(value):
    value = optional(value)
    require(value is not None, "missing identifier")
    return value


def money(value, positive=False, optional_value=False):
    if optional_value and optional(value) is None:
        return None
    n = Decimal(key(value))
    require(n.is_finite(), "non-finite numeric value")
    require(n > 0 if positive else n >= 0, "invalid amount/rate sign")
    return n


def positive_int(value):
    n = int(key(value))
    require(0 < n <= 2147483647, "invalid positive integer")
    return n


def day(value, nullable=False):
    if nullable and optional(value) is None:
        return None
    return date.fromisoformat(key(value))


def timestamp(value):
    d = datetime.fromisoformat(key(value).replace("Z", "+00:00"))
    require(d.utcoffset() is not None, "timestamp missing timezone")
    return d.isoformat()


def enum(value, options):
    value = key(value).upper()
    require(value in options, f"invalid category: {value}")
    return value


def currency(value):
    v = key(value).upper()
    require(re.fullmatch("[A-Z]{3}", v) is not None, "invalid currency format")
    return v



def transform(data, run_id):
    out = {name: [] for name in COLUMNS}
    seen = {name: set() for name in COLUMNS}
    rejects = []
    accounts, customer_accounts, applications, loans, loan_apps, installments = {}, set(), {}, {}, set(), set()

    def add(source, target, r, builder):
        try:
            row = builder(r)
            require(row[0] not in seen[target], "duplicate identifier")
            seen[target].add(row[0])
            out[target].append(row)
            return row
        except (ValueError, TypeError, InvalidOperation, OverflowError) as e:
            rejects.append((run_id, source, r.get(KEYS[source]), str(e), json.dumps(r, ensure_ascii=False)))
            return None

    for source in ("individuals", "organizations"):
        kind = "INDIVIDUAL" if source == "individuals" else "ORGANIZATION"
        for r in data[source]:
            add(source, "customers", r, lambda x: (key(x["cust_id"]), kind, optional(x["country"])))

    for r in data["accounts"]:
        row = add("accounts", "accounts", r, lambda x: (
            key(x["acct_id"]), optional(x["type"]), optional(x["acct_stat"]),
            currency(x["acct_rptng_crncy"]), money(x["initial_deposit"], optional_value=True),
            optional(x["bank_id"]), optional(x["branch_id"])))
        if row:
            accounts[row[0]] = row[3]

    def mapping(r):
        c, a = key(r["cust_id"]), key(r["acct_id"])
        require(c in seen["customers"] and a in accounts, "unknown customer or account")
        return key(r["cust_acct_mapping_id"]), c, a, optional(r["cust_acct_role"])

    for r in data["account_mapping"]:
        row = add("account_mapping", "account_mapping", r, mapping)
        if row:
            customer_accounts.add((row[1], row[2]))

    def transaction(r):
        a, b = key(r["orig_acct"]), key(r["bene_acct"])
        require(a in accounts and b in accounts, "unknown transaction account")
        require(accounts[a] == accounts[b], "currency ambiguous across accounts")
        sar = key(r["is_sar"]).lower()
        require(sar in {"true", "false"}, "invalid SAR boolean")
        alert = optional(r["alert_id"])
        return (key(r["tran_id"]), a, b, key(r["tx_type"]).upper(),
                money(r["base_amt"], positive=True), accounts[a], timestamp(r["tran_timestamp"]),
                sar, None if alert == "-1" else alert)

    for r in data["transactions"]:
        add("transactions", "transactions", r, transaction)

    def application(r):
        c, a = key(r["cust_id"]), key(r["acct_id"])
        require((c, a) in customer_accounts, "unknown customer-account pair")
        start, end = day(r["application_date"]), day(r["snapshot_date"])
        decision = enum(r["decision"], {"APPROVED", "REJECTED", "PENDING"})
        decided = day(r["decision_date"], nullable=True)
        require(start <= end, "application after snapshot")
        require((decision == "PENDING" and decided is None) or
                (decision != "PENDING" and decided is not None and start <= decided <= end),
                "decision date inconsistent")
        return (key(r["application_id"]), c, a, enum(r["product_type"], PRODUCTS),
                start, money(r["requested_amount"], positive=True), currency(r["currency"]),
                positive_int(r["requested_term_months"]), decision, decided, end)

    for r in data["credit_applications"]:
        row = add("credit_applications", "credit_applications", r, application)
        if row:
            applications[row[0]] = row

    def loan(r):
        app_id = key(r["application_id"])
        app = applications.get(app_id)
        c, a = key(r["cust_id"]), key(r["acct_id"])
        require(app is not None and app[8] == "APPROVED" and (c, a) == (app[1], app[2]),
                "missing or inconsistent approved application")
        require(app_id not in loan_apps, "application already linked to a loan")
        start, end = day(r["disbursement_date"]), day(r["snapshot_date"])
        product, cur = enum(r["product_type"], PRODUCTS), currency(r["currency"])
        require(app[9] <= start <= end and app[10] == end, "disbursement/snapshot inconsistent")
        require(product == app[3] and cur == app[6], "application product/currency mismatch")
        return (key(r["loan_id"]), app_id, c, a, product, start, money(r["principal"], True),
                cur, money(r["annual_interest_rate_pct"]), positive_int(r["term_months"]),
                money(r["scheduled_monthly_payment"], True), end)

    for r in data["loans"]:
        row = add("loans", "loans", r, loan)
        if row:
            loans[row[0]] = row
            loan_apps.add(row[1])

    def repayment(r):
        loan_id = key(r["loan_id"])
        l = loans.get(loan_id)
        require(l is not None, "unknown loan")
        n = positive_int(r["installment_number"])
        require(n <= l[9] and (loan_id, n) not in installments, "invalid or duplicate installment number")
        due, snapshot = day(r["due_date"]), day(r["snapshot_date"])
        paid_date = day(r["paid_date"], True)
        amount, principal, interest, paid = (money(r[k]) for k in
            ("scheduled_amount", "scheduled_principal", "scheduled_interest", "paid_amount"))
        require(amount > 0 and amount == principal + interest and paid <= amount,
                "inconsistent installment amounts")
        require(l[5] < due and snapshot == l[11], "due/snapshot date inconsistent")
        require((paid == 0 and paid_date is None) or
                (paid > 0 and paid_date is not None and l[5] <= paid_date <= snapshot),
                "payment date/amount inconsistent")
        cur = currency(r["currency"])
        require(cur == l[7], "loan currency mismatch")
        status = enum(r["payment_status"], STATUSES)
        expected = ("NOT_DUE" if due > snapshot else
                    ("PAID_ON_TIME" if paid_date <= due else "PAID_LATE") if paid == amount else
                    "PARTIAL" if paid > 0 else "OVERDUE" if due < snapshot else "UNPAID")
        require(status == expected and (due <= snapshot or paid == 0), "installment status inconsistent")
        return (key(r["installment_id"]), loan_id, n, due, amount, principal, interest,
                paid, paid_date, cur, status, snapshot)

    for r in data["repayments"]:
        row = add("repayments", "repayments", r, repayment)
        if row:
            installments.add((row[1], row[2]))

    return out, rejects


def csv_text(rows):
    stream = io.StringIO(newline="")
    csv.writer(stream, lineterminator="\n").writerows(rows)
    return stream.getvalue()



STAGING_DDL = "CREATE SCHEMA IF NOT EXISTS staging;\nCREATE SCHEMA IF NOT EXISTS etl_audit;\nCREATE TABLE IF NOT EXISTS staging.customers (\n  cust_id text PRIMARY KEY, customer_type text NOT NULL CHECK(customer_type IN ('INDIVIDUAL','ORGANIZATION')), country text\n);\nCREATE TABLE IF NOT EXISTS staging.accounts (\n  acct_id text PRIMARY KEY, account_type text, account_status text, currency text NOT NULL,\n  initial_deposit numeric, bank_id text, branch_id text\n);\nCREATE TABLE IF NOT EXISTS staging.account_mapping (\n  mapping_id text PRIMARY KEY, cust_id text NOT NULL REFERENCES staging.customers,\n  acct_id text NOT NULL REFERENCES staging.accounts, account_role text\n);\nCREATE TABLE IF NOT EXISTS staging.transactions (\n  tran_id text PRIMARY KEY, orig_acct text NOT NULL REFERENCES staging.accounts,\n  bene_acct text NOT NULL REFERENCES staging.accounts, tx_type text NOT NULL,\n  amount numeric NOT NULL CHECK(amount > 0), currency text NOT NULL,\n  transaction_ts timestamptz NOT NULL, is_sar boolean NOT NULL, alert_id text\n);\nCREATE TABLE IF NOT EXISTS staging.credit_applications (\n  application_id text PRIMARY KEY, cust_id text NOT NULL REFERENCES staging.customers,\n  acct_id text NOT NULL REFERENCES staging.accounts, product_type text NOT NULL,\n  application_date date NOT NULL, requested_amount numeric NOT NULL CHECK(requested_amount > 0),\n  currency text NOT NULL, requested_term_months integer NOT NULL CHECK(requested_term_months > 0),\n  decision text NOT NULL CHECK(decision IN ('APPROVED','REJECTED','PENDING')),\n  decision_date date, snapshot_date date NOT NULL\n);\nCREATE TABLE IF NOT EXISTS staging.loans (\n  loan_id text PRIMARY KEY, application_id text NOT NULL UNIQUE REFERENCES staging.credit_applications,\n  cust_id text NOT NULL REFERENCES staging.customers, acct_id text NOT NULL REFERENCES staging.accounts,\n  product_type text NOT NULL, disbursement_date date NOT NULL, principal numeric NOT NULL CHECK(principal > 0),\n  currency text NOT NULL, annual_interest_rate_pct numeric NOT NULL CHECK(annual_interest_rate_pct >= 0),\n  term_months integer NOT NULL CHECK(term_months > 0), scheduled_monthly_payment numeric NOT NULL,\n  snapshot_date date NOT NULL\n);\nCREATE TABLE IF NOT EXISTS staging.repayments (\n  installment_id text PRIMARY KEY, loan_id text NOT NULL REFERENCES staging.loans,\n  installment_number integer NOT NULL CHECK(installment_number > 0), due_date date NOT NULL,\n  scheduled_amount numeric NOT NULL CHECK(scheduled_amount > 0),\n  scheduled_principal numeric NOT NULL CHECK(scheduled_principal >= 0),\n  scheduled_interest numeric NOT NULL CHECK(scheduled_interest >= 0),\n  paid_amount numeric NOT NULL CHECK(paid_amount >= 0 AND paid_amount <= scheduled_amount),\n  paid_date date, currency text NOT NULL, payment_status text NOT NULL,\n  snapshot_date date NOT NULL, UNIQUE(loan_id, installment_number),\n  CHECK(scheduled_amount = scheduled_principal + scheduled_interest),\n  CHECK(paid_date IS NULL OR paid_date <= snapshot_date)\n);\nCREATE TABLE IF NOT EXISTS etl_audit.runs (\n  run_id text PRIMARY KEY, executed_at timestamptz NOT NULL DEFAULT now(),\n  source_rows bigint NOT NULL, loaded_rows bigint NOT NULL, rejected_rows bigint NOT NULL,\n  CHECK(source_rows = loaded_rows + rejected_rows)\n);\nCREATE TABLE IF NOT EXISTS etl_audit.rejected_records (\n  run_id text NOT NULL REFERENCES etl_audit.runs, source_table text NOT NULL,\n  source_key text, reason text NOT NULL, record jsonb NOT NULL\n);\n"

def connection():
    return PostgresHook(postgres_conn_id=CONNECTION_ID).get_conn()


def copy_records(cur, table, columns, rows):
    command = f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT CSV)"
    payload = csv_text(rows)
    if hasattr(cur, "copy"):  # psycopg 3
        with cur.copy(command) as stream:
            stream.write(payload)
    else:  # psycopg 2
        cur.copy_expert(command, io.StringIO(payload))


@dag(
    dag_id="banking_credit_etl",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["banking", "postgresql", "etl", "data-quality"],
)
def banking_credit_etl():

    @task
    def profile_raw():
        counts = {}
        with closing(connection()) as conn, conn:
            with conn.cursor() as cur:
                for name, (table, projection) in SOURCES.items():
                    identifier = KEYS[name]
                    if name in ("individuals", "organizations"):
                        identifier = '"partyId"'
                    cur.execute(f"""SELECT COUNT(*),
                        COUNT(*) FILTER (WHERE NULLIF(btrim({identifier}), '') IS NULL),
                        COUNT(NULLIF(btrim({identifier}), '')) -
                        COUNT(DISTINCT NULLIF(btrim({identifier}), ''))
                        FROM {table}""")
                    total, missing, duplicates = cur.fetchone()
                    require(total > 0 and missing == 0 and duplicates == 0,
                            f"Raw key checks failed for {name}: {total=}, {missing=}, {duplicates=}")
                    counts[name] = total
                    print(f"RAW {name}: {total:,} records, zero missing or duplicate IDs")
        require(sum(counts.values()) == sum(EXPECTED.values()), "Unexpected source snapshot size")
        return counts  # Only small counts, not source rows, in XCom.

    @task
    def extract_transform_load(source_counts):
        context = get_current_context()
        run_key = str(uuid.uuid5(uuid.NAMESPACE_URL, "banking_credit_etl:" + context["run_id"]))
        with closing(connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                cur.execute("SET LOCAL TIME ZONE 'UTC'")
                # Serialize refreshes initiated by this DAG.
                cur.execute("SELECT pg_advisory_xact_lock(3819341)")
                data = {}
                for name, (table, projection) in SOURCES.items():
                    cur.execute(f"SELECT {projection} FROM {table}")
                    cols = [d[0] for d in cur.description]
                    data[name] = [dict(zip(cols, row)) for row in cur.fetchall()]
                    require(len(data[name]) == source_counts[name], f"Source row count changed: {name}")
                    print(f"EXTRACT {name}: {len(data[name]):,}")
                out, rejects = transform(data, run_key)
                counts = {name: len(rows) for name, rows in out.items()}
                source_total = sum(map(len, data.values()))
                loaded_total = sum(counts.values())
                require(source_total == loaded_total + len(rejects), "ETL reconciliation failed")
                # This known clean demo snapshot must have no rejects. Leave old staging intact otherwise.
                if rejects:
                    print(f"REJECTED: {len(rejects)}; sample reasons: {[r[3] for r in rejects[:5]]}")
                    raise ValueError("Rejected records: staging refresh cancelled")
                require(counts == EXPECTED, f"Snapshot mismatch: {counts}")
                cur.execute(STAGING_DDL)
                cur.execute("TRUNCATE " + ", ".join("staging." + name for name in COLUMNS))
                for name, cols in COLUMNS.items():
                    copy_records(cur, "staging." + name, cols.split(), out[name])
                    cur.execute(f"SELECT COUNT(*) FROM staging.{name}")
                    require(cur.fetchone()[0] == counts[name], f"Loaded count mismatch: {name}")
                    print(f"LOAD staging.{name}: {counts[name]:,}")
                cur.execute("""
                    INSERT INTO etl_audit.runs(run_id,source_rows,loaded_rows,rejected_rows)
                    VALUES (%s,%s,%s,0)
                    ON CONFLICT (run_id) DO UPDATE SET executed_at=now(),
                    source_rows=EXCLUDED.source_rows,loaded_rows=EXCLUDED.loaded_rows,
                    rejected_rows=EXCLUDED.rejected_rows
                """, (run_key, source_total, loaded_total))
        print(f"SUCCESS: {source_total:,} extracted = {loaded_total:,} loaded + 0 rejected")
        return {"run_id": run_key, "counts": counts}

    @task
    def reconcile_staging(result):
        with closing(connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                for name, expected in result["counts"].items():
                    cur.execute(f"SELECT COUNT(*) FROM staging.{name}")
                    require(cur.fetchone()[0] == expected, f"Staging count mismatch: {name}")
                cur.execute("SELECT source_rows, loaded_rows, rejected_rows FROM etl_audit.runs WHERE run_id=%s",
                            (result["run_id"],))
                actual = cur.fetchone()
                require(actual == (sum(EXPECTED.values()),sum(EXPECTED.values()),0), "Audit mismatch")
                cur.execute("SELECT currency, SUM(principal) FROM staging.loans GROUP BY currency")
                principal = dict(cur.fetchall())
                require(principal == {"MAD": Decimal("61426000.00")}, "Loan principal mismatch")
                cur.execute("SELECT currency, SUM(amount), COUNT(*) FILTER (WHERE is_sar) FROM staging.transactions GROUP BY currency")
                transactions = cur.fetchall()
                require(transactions == [("USD", Decimal("65700680.37"), 65)], "Transaction reconciliation failed")
                print(f"PASS: Principal {principal}; transaction volume/SAR {transactions}")
                cur.execute("""
                    SELECT SUM(scheduled_amount-paid_amount)
                    FROM staging.repayments
                    WHERE due_date < snapshot_date AND scheduled_amount > paid_amount AND currency='MAD'
                """)
                require(cur.fetchone()[0] == Decimal("1439412.21"), "Overdue amount mismatch")
        print("PASS: all seven staging counts, ETL audit and three business totals reconciled")
        return result

    @task
    def export_staging(result):
        folder = Path("/opt/airflow/exports") / result["run_id"]
        folder.mkdir(parents=True, exist_ok=True)
        with closing(connection()) as conn, conn:
            with conn.cursor() as cur:
                cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
                cur.execute("SET LOCAL TIME ZONE 'UTC'")
                for name, columns in COLUMNS.items():
                    cur.execute(f"SELECT {', '.join(columns.split())} FROM staging.{name} ORDER BY {columns.split()[0]}")
                    tmp = folder / (name + ".tmp")
                    count = 0
                    with tmp.open("w", encoding="utf-8", newline="") as f:
                        writer = csv.writer(f)
                        writer.writerow(columns.split())
                        for row in cur:
                            writer.writerow(row)
                            count += 1
                    require(count == result["counts"][name], f"Export count mismatch: {name}")
                    tmp.replace(folder / (name + ".csv"))
                    print(f"EXPORT {name}: {count:,} rows")
        manifest = {"run_id": result["run_id"], "rows": result["counts"], "total_rows": sum(result["counts"].values())}
        (folder / "manifest.json").write_text(json.dumps(manifest,indent=2), encoding="utf-8")
        print(f"SUCCESS: exports ready in {folder}; manual Databricks handoff")
        return str(folder)

    export_staging(reconcile_staging(extract_transform_load(profile_raw())))


banking_credit_etl()

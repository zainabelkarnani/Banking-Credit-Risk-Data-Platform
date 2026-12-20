"""Extract from raw PostgreSQL, transform in Python, load typed staging.
Python 3.10+ standard library. Docker Compose must be running.
Run from project root: python etl/run_etl.py
"""
import csv
import io
import json
import re
import subprocess
import uuid
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PSQL = ["docker", "compose", "-f", str(ROOT / "database/compose.postgres.yml"),
        "exec", "-T", "postgres", "psql", "-X", "-q", "-v", "ON_ERROR_STOP=1",
        "-U", "banking", "-d", "banking"]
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


def extract_all():
    data = {}
    for name, (table, projection) in SOURCES.items():
        sql = f"COPY (SELECT {projection} FROM {table}) TO STDOUT WITH (FORMAT CSV, HEADER TRUE)"
        raw = subprocess.run(PSQL + ["-c", sql], check=True, stdout=subprocess.PIPE).stdout
        rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"))))
        data[name] = rows
        print(f"EXTRACT {name}: {len(rows):,}", flush=True)
    return data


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


def copy_sql(table, columns, rows):
    return f"COPY {table} ({', '.join(columns)}) FROM STDIN WITH (FORMAT CSV);\n" + csv_text(rows) + "\\.\n"


def make_load_sql(out, rejects, run_id, source_count):
    loaded = sum(map(len, out.values()))
    require(source_count == loaded + len(rejects), "row count reconciliation failed")
    ddl = (ROOT / "etl/staging_schema.sql").read_text(encoding="utf-8")
    chunks = ["BEGIN;\n", ddl, "\nTRUNCATE " + ", ".join("staging." + n for n in COLUMNS) + ";\n"]
    for name, columns in COLUMNS.items():
        chunks.append(copy_sql("staging." + name, columns.split(), out[name]))
    chunks.append(copy_sql("etl_audit.runs", ["run_id", "source_rows", "loaded_rows", "rejected_rows"],
                           [(run_id, source_count, loaded, len(rejects))]))
    chunks.append(copy_sql("etl_audit.rejected_records", ["run_id", "source_table", "source_key", "reason", "record"], rejects))
    for name, rows in out.items():
        chunks.append(f"DO $$ BEGIN IF (SELECT COUNT(*) FROM staging.{name}) <> {len(rows)} THEN RAISE EXCEPTION 'count mismatch: {name}'; END IF; END; $$;\n")
    chunks.append("COMMIT;\n")
    return "".join(chunks)


def export(out):
    folder = ROOT / "data/processed/staging"
    folder.mkdir(parents=True, exist_ok=True)
    for name, rows in out.items():
        with (folder / (name + ".csv")).open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(COLUMNS[name].split())
            writer.writerows(rows)
    return folder


def main():
    run_id = str(uuid.uuid4())
    sources = extract_all()
    out, rejects = transform(sources, run_id)
    count = sum(map(len, sources.values()))
    for name, rows in out.items():
        print(f"TRANSFORM {name}: {len(rows):,}", flush=True)
    print(f"REJECTED: {len(rejects):,}", flush=True)
    if rejects:
        print("First rejection reasons:", [r[3] for r in rejects[:5]], flush=True)
    sql = make_load_sql(out, rejects, run_id, count)
    subprocess.run(PSQL, input=sql.encode("utf-8"), check=True)
    folder = export(out)
    print(f"SUCCESS: {count:,} extracted = {sum(map(len,out.values())):,} loaded + {len(rejects):,} rejected")
    print(f"Run ID: {run_id}")
    print(f"CSV staging exports: {folder}")


if __name__ == "__main__":
    main()

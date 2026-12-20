"""Synthetic retail credit source. Python 3.10+, standard library only.

Run from anywhere after placing this script in PROJECT_ROOT/simulation/.
The simulation is fictional; no actual bank credit policies are represented.
"""
import argparse
import calendar
import csv
import random
from collections import Counter
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CENT = Decimal("0.01")


def money(value):
    return Decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


def add_months(day, months):
    year, month = divmod(day.year * 12 + day.month - 1 + months, 12)
    month += 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def save(path, data):
    if not data:
        raise ValueError(f"No rows to export: {path.name}")
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(data[0]))
        writer.writeheader()
        writer.writerows(data)
    print(f"{path.name}: {len(data):,} records")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "AMLSim" / "outputs" / "sample")
    parser.add_argument("--output", type=Path, default=ROOT / "credit_system" / "outputs")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--applications", type=int, default=500)
    args = parser.parse_args()
    rng = random.Random(args.seed)

    # Read only business keys; never use artificial names, SSNs or addresses.
    accounts = {r["acct_id"] for r in rows(args.source / "accounts.csv")}
    individuals = {r["partyId"] for r in rows(args.source / "individuals-bulkload.csv")
                   if r["partyId"]}
    links = {}
    for r in rows(args.source / "accountMapping.csv"):
        cust, acct = r["cust_id"], r["acct_id"]
        if cust in individuals and acct in accounts:
            links.setdefault(cust, set()).add(acct)
    customers = sorted(links)
    if not 1 <= args.applications <= len(customers):
        raise ValueError(f"Choose --applications between 1 and {len(customers)}")

    # The credit snapshot shares the historical timeline of the AMLSim source.
    dates = [date.fromisoformat(r["tran_timestamp"][:10])
             for r in rows(args.source / "transactions.csv")]
    if not dates:
        raise ValueError("AMLSim transactions.csv is empty")
    start, as_of = min(dates), max(dates)
    if (as_of - start).days < 180:
        raise ValueError("At least 180 days of transaction history required")

    applications, loans, repayments = [], [], []
    products = {
        "PERSONAL": (10_000, 150_000, [12, 24, 36], 600, 950),
        "AUTO": (50_000, 250_000, [24, 36, 48, 60], 500, 850),
        "MORTGAGE": (200_000, 900_000, [120, 180, 240], 350, 650),
    }
    for i, cust in enumerate(rng.sample(customers, args.applications), 1):
        acct = rng.choice(sorted(links[cust]))
        product = rng.choices(list(products), weights=[60, 25, 15])[0]
        low, high, terms, min_bps, max_bps = products[product]
        amount = Decimal(rng.randrange(low // 1000, high // 1000 + 1) * 1000)
        term = rng.choice(terms)
        annual_rate = Decimal(rng.randint(min_bps, max_bps)) / Decimal(10000)
        application_date = start + timedelta(days=rng.randint(0, (as_of - start).days))
        if (as_of - application_date).days < 7:
            decision = "PENDING"
            decision_date = None
        else:
            decision = rng.choices(["APPROVED", "REJECTED"], weights=[80, 20])[0]
            decision_date = application_date + timedelta(days=rng.randint(1, 7))

        application_id = f"APP{i:06d}"
        applications.append(dict(
            application_id=application_id, cust_id=cust, acct_id=acct,
            product_type=product, application_date=application_date,
            requested_amount=money(amount), currency="MAD", requested_term_months=term,
            decision=decision, decision_date=decision_date or "", snapshot_date=as_of,
        ))
        if decision != "APPROVED":
            continue

        loan_id = f"LN{i:06d}"
        disbursement = decision_date
        monthly_rate = annual_rate / Decimal(12)
        installment = money(amount * monthly_rate / (1 - (1 + monthly_rate) ** (-term)))
        principal_left = amount
        loans.append(dict(
            loan_id=loan_id, application_id=application_id, cust_id=cust, acct_id=acct,
            product_type=product, disbursement_date=disbursement, principal=money(amount),
            currency="MAD", annual_interest_rate_pct=money(annual_rate * 100),
            term_months=term, scheduled_monthly_payment=installment, snapshot_date=as_of,
        ))
        # Scheduled and actual payment are explicitly separated within each
        # installment snapshot. One payment per installment in this MVP.
        for n in range(1, term + 1):
            due = add_months(disbursement, n)
            interest = money(principal_left * monthly_rate)
            principal_due = min(principal_left, installment - interest)
            if n == term:
                principal_due = principal_left
            scheduled = money(principal_due + interest)
            principal_left -= principal_due
            paid_amount, paid_date = Decimal("0.00"), None
            if due > as_of:
                status = "NOT_DUE"
            else:
                event = rng.choices(["ON_TIME", "LATE", "PARTIAL", "UNPAID"],
                                    weights=[82, 9, 4, 5])[0]
                if event != "UNPAID":
                    delay = 0 if event in ("ON_TIME", "PARTIAL") else rng.randint(1, 45)
                    candidate_date = due + timedelta(days=delay)
                    if candidate_date <= as_of:
                        paid_date = candidate_date
                        paid_amount = (money(scheduled * Decimal("0.5"))
                                       if event == "PARTIAL" else scheduled)
                if paid_amount == scheduled:
                    status = "PAID_ON_TIME" if paid_date <= due else "PAID_LATE"
                elif paid_amount > 0:
                    status = "PARTIAL"
                else:
                    status = "UNPAID" if due == as_of else "OVERDUE"
            repayments.append(dict(
                installment_id=f"{loan_id}-{n:03d}", loan_id=loan_id,
                installment_number=n, due_date=due, scheduled_amount=scheduled,
                scheduled_principal=money(principal_due), scheduled_interest=interest,
                paid_amount=paid_amount, paid_date=paid_date or "", currency="MAD",
                payment_status=status, snapshot_date=as_of,
            ))
        assert principal_left == 0, f"Amortization does not reconcile: {loan_id}"

    args.output.mkdir(parents=True, exist_ok=True)
    save(args.output / "credit_applications.csv", applications)
    if loans:
        save(args.output / "loans.csv", loans)
        save(args.output / "repayments.csv", repayments)
    else:
        raise ValueError("No approved loans; increase applications or change seed")
    print(f"Observation period: {start} to {as_of}")
    print("Decisions:", dict(Counter(r["decision"] for r in applications)))
    print("Installment statuses:", dict(Counter(r["payment_status"] for r in repayments)))
    print("Output:", args.output.resolve())


if __name__ == "__main__":
    main()

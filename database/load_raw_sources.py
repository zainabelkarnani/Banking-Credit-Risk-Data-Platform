"""Load the source CSV snapshots into PostgreSQL raw schemas.

Only Python standard library and Docker Compose are needed.
Run from any working directory. All raw columns are stored as TEXT.
This is an atomic, repeatable full refresh for the demonstration.
"""
import argparse
import csv
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCES = {
    "raw_core_banking": (
        ROOT / "simulation" / "AMLSim" / "outputs" / "sample",
        "/sources/core_banking",
        {
            "accounts": "accounts.csv",
            "account_mapping": "accountMapping.csv",
            "individuals": "individuals-bulkload.csv",
            "organizations": "organizations-bulkload.csv",
            "transactions": "transactions.csv",
            "alert_accounts": "alert_accounts.csv",
            "alert_transactions": "alert_transactions.csv",
            "sar_accounts": "sar_accounts.csv",
            "cash_transactions": "cash_tx.csv",
        },
    ),
    "raw_credit": (
        ROOT / "simulation" / "credit_system" / "outputs",
        "/sources/credit_system",
        {
            "credit_applications": "credit_applications.csv",
            "loans": "loans.csv",
            "repayments": "repayments.csv",
        },
    ),
}


def identifier(value):
    if not value or "\x00" in value or len(value.encode("utf-8")) > 63:
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return '"' + value.replace('"', '""') + '"'


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def inspect_csv(path):
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, [])
        if not header or any(not h.strip() for h in header):
            raise ValueError(f"Missing or empty CSV header in {path}")
        if len(header) != len(set(header)):
            raise ValueError(f"Duplicate column names in {path}")
        count = 0
        for row in reader:
            if len(row) != len(header):
                raise ValueError(f"Wrong number of fields in {path}, CSV line {reader.line_num}")
            count += 1
    return header, count


def build_sql(sources):
    commands = ["BEGIN;"]
    tables = []
    for schema, (folder, mount, files) in sources.items():
        commands.append(f"CREATE SCHEMA IF NOT EXISTS {identifier(schema)};")
        for table, filename in files.items():
            header, count = inspect_csv(folder / filename)
            target = f"{identifier(schema)}.{identifier(table)}"
            cols = ", ".join(identifier(h) for h in header)
            definitions = ", ".join(f"{identifier(h)} TEXT" for h in header)
            commands.extend([
                f"CREATE TABLE IF NOT EXISTS {target} ({definitions});",
                f"TRUNCATE TABLE {target};",
                f"COPY {target} ({cols}) FROM {literal(mount + '/' + filename)} WITH (FORMAT CSV, HEADER TRUE, ENCODING 'UTF8');",
                f"DO $$ BEGIN IF (SELECT COUNT(*) FROM {target}) <> {count} THEN "
                f"RAISE EXCEPTION 'Row count mismatch for {schema}.{table}'; END IF; END; $$;",
            ])
            tables.append((schema + "." + table, target))
            print(f"Source {filename}: {count:,} rows", flush=True)
    commands.append("COMMIT;")
    commands.append("SELECT * FROM (" + " UNION ALL ".join(
        f"SELECT {literal(label)} AS source_table, COUNT(*) AS row_count FROM {target}"
        for label, target in tables
    ) + ") AS totals ORDER BY source_table;")
    return "\n".join(commands) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Validate CSV and print SQL only")
    args = parser.parse_args()
    sql = build_sql(SOURCES)
    if args.dry_run:
        print(sql)
        return
    command = [
        "docker", "compose", "-f", str(ROOT / "database" / "compose.postgres.yml"),
        "exec", "-T", "postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1",
        "-U", "banking", "-d", "banking",
    ]
    subprocess.run(command, input=sql.encode("utf-8"), check=True)
    print("SUCCESS: all raw source tables loaded and row counts reconciled.")


if __name__ == "__main__":
    main()

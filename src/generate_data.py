"""
generate_data.py  -  Creates fake (but realistic) bank data for the project.

It plays the role of the bank's "source system". It produces two kinds of output:

1. Reference data (created once):
     data/reference/accounts.csv    - 20,000 bank customers' accounts
     data/reference/merchants.csv   - 500 shops/companies customers pay

2. A nightly batch (one per business day):
     data/incoming/transactions_YYYY-MM-DD.csv       - ~500,000 transactions
     data/incoming/transactions_YYYY-MM-DD.ctl.json  - the "control file"

   A control file is a small summary the source system sends alongside the
   data: "this file has N rows and the amounts add up to $X". Real banks do
   this so the receiver can prove nothing was lost. We use it in Part 4.

   About 0.3% of rows are deliberately broken (missing account, bad amount,
   bad date, duplicates...) because real data is never perfectly clean and
   our pipeline must catch these.

Usage:
    python src/generate_data.py reference
    python src/generate_data.py batch --date 2026-12-01 --rows 500000
"""
import argparse
import hashlib
import json
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

PROJECT_DIR = Path(__file__).resolve().parent.parent
REF_DIR = PROJECT_DIR / "data" / "reference"
INCOMING_DIR = PROJECT_DIR / "data" / "incoming"

N_ACCOUNTS = 20_000
N_MERCHANTS = 500

TXN_TYPES = ["PAYMENT", "TRANSFER", "DEPOSIT", "WITHDRAWAL", "REFUND"]
TXN_TYPE_WEIGHTS = [0.55, 0.15, 0.12, 0.12, 0.06]
CHANNELS = ["ONLINE", "POS", "MOBILE", "ATM", "BRANCH"]
STATUSES = ["COMPLETED", "PENDING", "DECLINED"]
STATUS_WEIGHTS = [0.94, 0.04, 0.02]
MERCHANT_CATEGORIES = ["Groceries", "Restaurants", "Travel", "Utilities", "Retail",
                       "Healthcare", "Entertainment", "Fuel", "Education", "Insurance"]


# ---------------------------------------------------------------------------
# Reference data
# ---------------------------------------------------------------------------
def make_reference(seed: int = 42) -> None:
    """Create the accounts and merchants lists (the 'who' behind transactions)."""
    REF_DIR.mkdir(parents=True, exist_ok=True)
    fake = Faker("en_US")
    Faker.seed(seed)
    rng = np.random.default_rng(seed)

    accounts = pd.DataFrame({
        "account_id": [f"ACC-{100000 + i}" for i in range(N_ACCOUNTS)],
        "customer_name": [fake.name() for _ in range(N_ACCOUNTS)],
        "segment": rng.choice(["Retail", "Premier", "Small Business", "Student"],
                              N_ACCOUNTS, p=[0.6, 0.15, 0.15, 0.10]),
        "state": [fake.state_abbr() for _ in range(N_ACCOUNTS)],
        "opened_date": [fake.date_between(start_date="-15y", end_date="-30d")
                        for _ in range(N_ACCOUNTS)],
    })
    merchants = pd.DataFrame({
        "merchant_id": [f"MER-{1000 + i}" for i in range(N_MERCHANTS)],
        "merchant_name": [fake.company() for _ in range(N_MERCHANTS)],
        "category": rng.choice(MERCHANT_CATEGORIES, N_MERCHANTS),
    })
    accounts.to_csv(REF_DIR / "accounts.csv", index=False)
    merchants.to_csv(REF_DIR / "merchants.csv", index=False)
    print(f"Wrote {len(accounts):,} accounts and {len(merchants):,} merchants to {REF_DIR}")


# ---------------------------------------------------------------------------
# Nightly transaction batch
# ---------------------------------------------------------------------------
def make_batch(batch_date: date, n_rows: int, dirty_rate: float = 0.003,
               out_dir: Path = INCOMING_DIR, quiet: bool = False) -> Path:
    """Create one night's transaction file plus its control file (tests pass their own out_dir)."""
    out_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(int(batch_date.strftime("%Y%m%d")))  # same date -> same data
    day = batch_date.strftime("%Y%m%d")

    txn_type = rng.choice(TXN_TYPES, n_rows, p=TXN_TYPE_WEIGHTS)
    # Amounts: most transactions are small, a few are large (log-normal shape).
    amount = np.round(rng.lognormal(mean=3.6, sigma=1.1, size=n_rows), 2)
    amount = np.clip(amount, 0.50, 25_000)
    big = np.isin(txn_type, ["TRANSFER", "DEPOSIT"])
    amount[big] = np.round(amount[big] * 6, 2)  # transfers/deposits are bigger

    # Merchants only make sense for card payments and refunds.
    merchant = np.where(np.isin(txn_type, ["PAYMENT", "REFUND"]),
                        np.array([f"MER-{1000 + i}" for i in rng.integers(0, N_MERCHANTS, n_rows)]),
                        "")
    channel = rng.choice(CHANNELS, n_rows, p=[0.35, 0.30, 0.25, 0.07, 0.03])
    channel[txn_type == "WITHDRAWAL"] = "ATM"
    is_transfer = txn_type == "TRANSFER"  # transfers happen online, on mobile or in a branch
    channel[is_transfer] = rng.choice(["ONLINE", "MOBILE", "BRANCH"], is_transfer.sum(), p=[0.5, 0.4, 0.1])

    seconds = np.sort(rng.integers(0, 86_400, n_rows))
    start = datetime.combine(batch_date, datetime.min.time())
    timestamps = pd.to_datetime(start) + pd.to_timedelta(seconds, unit="s")

    df = pd.DataFrame({
        "transaction_id": [f"TXN-{day}-{i:07d}" for i in range(1, n_rows + 1)],
        "account_id": np.array([f"ACC-{100000 + i}" for i in rng.integers(0, N_ACCOUNTS, n_rows)]),
        "txn_timestamp": timestamps.strftime("%Y-%m-%d %H:%M:%S"),
        "amount": amount.astype(object),
        "currency": "USD",
        "txn_type": txn_type,
        "merchant_id": merchant,
        "channel": channel,
        "status": rng.choice(STATUSES, n_rows, p=STATUS_WEIGHTS),
    })
    df["amount"] = df["amount"].map(lambda x: f"{x:.2f}")

    # --- Deliberately break a small share of rows (what real feeds look like) ---
    n_dirty = int(n_rows * dirty_rate)
    dirty_idx = rng.choice(n_rows, n_dirty, replace=False)
    problems = rng.choice(["missing_account", "bad_amount", "negative_amount",
                          "bad_timestamp", "bad_currency", "duplicate"], n_dirty)
    for idx, problem in zip(dirty_idx, problems):
        if problem == "missing_account":
            df.at[idx, "account_id"] = ""
        elif problem == "bad_amount":
            df.at[idx, "amount"] = "N/A"
        elif problem == "negative_amount":
            df.at[idx, "amount"] = f"-{df.at[idx, 'amount']}"
        elif problem == "bad_timestamp":
            df.at[idx, "txn_timestamp"] = "2026-13-45 99:99:99"
        elif problem == "bad_currency":
            df.at[idx, "currency"] = "XXX"
        elif problem == "duplicate" and idx > 0:
            df.loc[idx] = df.loc[idx - 1]  # same transaction sent twice

    data_path = out_dir / f"transactions_{batch_date.isoformat()}.csv"
    df.to_csv(data_path, index=False)

    # --- Control file: what the source system says it sent ---
    numeric_amounts = pd.to_numeric(df["amount"], errors="coerce")
    control = {
        "batch_id": f"BATCH-{day}",
        "batch_date": batch_date.isoformat(),
        "file_name": data_path.name,
        "row_count": int(len(df)),
        "total_amount": round(float(numeric_amounts.sum()), 2),
        "file_md5": hashlib.md5(data_path.read_bytes()).hexdigest(),
        "generated_at": datetime.now().isoformat(timespec="seconds"),
    }
    ctl_path = data_path.with_suffix(".ctl.json")
    ctl_path.write_text(json.dumps(control, indent=2))

    if not quiet:
        print(f"Wrote {len(df):,} rows to {data_path.name}  "
              f"({data_path.stat().st_size / 1e6:.1f} MB, {n_dirty:,} deliberately bad rows)")
        print(f"Control file: {json.dumps(control)}")
    return data_path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("reference", help="create accounts and merchants")
    b = sub.add_parser("batch", help="create one nightly transaction file")
    b.add_argument("--date", required=True, help="business date, e.g. 2026-12-01")
    b.add_argument("--rows", type=int, default=500_000)
    b.add_argument("--days", type=int, default=1, help="create this many consecutive days")
    args = parser.parse_args()

    if args.command == "reference":
        make_reference()
    else:
        first = date.fromisoformat(args.date)
        for i in range(args.days):
            make_batch(first + timedelta(days=i), args.rows)


if __name__ == "__main__":
    main()

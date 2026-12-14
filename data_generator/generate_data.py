"""Generate synthetic insurance data with deliberate defects.

All data is fake. It exists so the pipeline can be built and tested
without touching real customer information.

Usage (local):
    python data_generator/generate_data.py --out data/raw --seed 42

Usage (incremental day file, run after the full load):
    python data_generator/generate_data.py --out data/raw --seed 42 --incremental 2026-12-14

In Databricks, set --out to a Unity Catalog volume, for example
/Volumes/workspace/insurance/raw
"""

from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

from faker import Faker

PRODUCTS = ["Motor", "Home", "Health", "Travel"]
REGIONS = ["North", "South", "East", "West", "Central"]
CLAIM_TYPES = {
    "Motor": ["Collision", "Theft", "Windscreen"],
    "Home": ["Flood", "Fire", "Burglary"],
    "Health": ["Inpatient", "Outpatient", "Dental"],
    "Travel": ["Cancellation", "Lost baggage", "Medical abroad"],
}
CLAIM_STATUSES = ["Open", "Approved", "Rejected", "Paid"]
PAYMENT_METHODS = ["Bank transfer", "Cheque", "Card refund"]

# Share of rows that receive each defect. Small on purpose: real defects are rare.
DEFECT_RATES = {
    "duplicate_claim": 0.02,      # same claim_id appears twice, second is a later version
    "null_claim_amount": 0.015,
    "negative_claim_amount": 0.005,
    "future_claim_date": 0.005,
    "invalid_date_string": 0.005,
    "orphan_claim": 0.01,         # policy_id that does not exist
    "messy_status": 0.03,         # whitespace / wrong case, e.g. "  approved "
    "blank_email": 0.02,
    "duplicate_customer": 0.01,   # exact duplicate row
}

TODAY = date(2026, 12, 7)


def iso(d: date | datetime) -> str:
    return d.isoformat()


def ts(d: date, rng: random.Random) -> str:
    """A timestamp string on day d with a random time."""
    t = datetime(d.year, d.month, d.day, rng.randint(8, 18), rng.randint(0, 59), rng.randint(0, 59))
    return t.strftime("%Y-%m-%d %H:%M:%S")


def make_customers(n: int, fake: Faker, rng: random.Random, manifest: dict) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        email = fake.email()
        if rng.random() < DEFECT_RATES["blank_email"]:
            email = ""
            manifest["blank_email"] += 1
        rows.append({
            "customer_id": f"C{i:06d}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "date_of_birth": iso(fake.date_of_birth(minimum_age=18, maximum_age=85)),
            "email": email,
            "region": rng.choice(REGIONS),
            "created_at": ts(TODAY - timedelta(days=rng.randint(400, 2000)), rng),
        })
    dupes = [dict(r) for r in rows if rng.random() < DEFECT_RATES["duplicate_customer"]]
    manifest["duplicate_customer"] += len(dupes)
    return rows + dupes


def make_policies(customers: list[dict], rng: random.Random) -> list[dict]:
    rows = []
    seen = set()
    pid = 0
    for c in customers:
        if c["customer_id"] in seen:  # skip the duplicate customer rows
            continue
        seen.add(c["customer_id"])
        for _ in range(rng.choice([1, 1, 1, 2, 2, 3])):
            pid += 1
            product = rng.choice(PRODUCTS)
            start = TODAY - timedelta(days=rng.randint(30, 900))
            rows.append({
                "policy_id": f"P{pid:07d}",
                "customer_id": c["customer_id"],
                "product": product,
                "start_date": iso(start),
                "end_date": iso(start + timedelta(days=365)),
                "annual_premium": round(rng.uniform(250, 4000), 2),
                "status": "Active" if start + timedelta(days=365) >= TODAY else "Lapsed",
                "updated_at": ts(start, rng),
            })
    return rows


def make_claims(policies: list[dict], rng: random.Random, manifest: dict, start_id: int = 1,
                claim_day: date | None = None, share: float = 0.35) -> list[dict]:
    rows = []
    cid = start_id - 1
    for p in policies:
        if rng.random() > share:
            continue
        cid += 1
        start = date.fromisoformat(p["start_date"])
        day = claim_day or start + timedelta(days=rng.randint(1, max(1, (TODAY - start).days)))
        claim = {
            "claim_id": f"CL{cid:07d}",
            "policy_id": p["policy_id"],
            "claim_date": iso(day),
            "reported_date": iso(day + timedelta(days=rng.randint(0, 20))),
            "claim_type": rng.choice(CLAIM_TYPES[p["product"]]),
            "claim_amount": round(rng.lognormvariate(7, 1), 2),
            "status": rng.choice(CLAIM_STATUSES),
            "updated_at": ts(day, rng),
        }
        r = rng.random
        if r() < DEFECT_RATES["null_claim_amount"]:
            claim["claim_amount"] = None
            manifest["null_claim_amount"] += 1
        elif r() < DEFECT_RATES["negative_claim_amount"]:
            claim["claim_amount"] = -abs(claim["claim_amount"])
            manifest["negative_claim_amount"] += 1
        if r() < DEFECT_RATES["future_claim_date"]:
            claim["claim_date"] = iso(TODAY + timedelta(days=rng.randint(10, 200)))
            manifest["future_claim_date"] += 1
        elif r() < DEFECT_RATES["invalid_date_string"]:
            claim["claim_date"] = rng.choice(["31/02/2026", "2026-13-01", "not a date"])
            manifest["invalid_date_string"] += 1
        if r() < DEFECT_RATES["orphan_claim"]:
            claim["policy_id"] = f"P9{rng.randint(100000, 999999)}"
            manifest["orphan_claim"] += 1
        if r() < DEFECT_RATES["messy_status"]:
            claim["status"] = rng.choice(["  ", ""]) + claim["status"].lower() + rng.choice([" ", "  ", ""])
            manifest["messy_status"] += 1
        rows.append(claim)
        if r() < DEFECT_RATES["duplicate_claim"]:
            later = dict(claim)
            later["status"] = "Paid"
            upd = datetime.strptime(claim["updated_at"], "%Y-%m-%d %H:%M:%S") + timedelta(days=rng.randint(1, 30))
            later["updated_at"] = upd.strftime("%Y-%m-%d %H:%M:%S")
            rows.append(later)
            manifest["duplicate_claim"] += 1
    return rows


def make_payments(claims: list[dict], rng: random.Random) -> list[dict]:
    rows = []
    pay_id = 0
    for c in claims:
        status = (c["status"] or "").strip().lower()
        if status != "paid" or c["claim_amount"] is None or c["claim_amount"] <= 0:
            continue
        pay_id += 1
        try:
            day = date.fromisoformat(c["reported_date"]) + timedelta(days=rng.randint(5, 60))
        except ValueError:
            day = TODAY
        rows.append({
            "payment_id": f"PY{pay_id:07d}",
            "claim_id": c["claim_id"],
            "payment_date": iso(day),
            "amount": round(c["claim_amount"] * rng.uniform(0.6, 1.0), 2),
            "method": rng.choice(PAYMENT_METHODS),
        })
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


def full_load(out: Path, n_customers: int, seed: int) -> dict:
    rng = random.Random(seed)
    fake = Faker("en_GB")
    Faker.seed(seed)
    manifest = {k: 0 for k in DEFECT_RATES}

    customers = make_customers(n_customers, fake, rng, manifest)
    policies = make_policies(customers, rng)
    claims = make_claims(policies, rng, manifest)
    payments = make_payments(claims, rng)

    write_csv(out / "customers" / "customers_full.csv", customers)
    write_csv(out / "policies" / "policies_full.csv", policies)
    write_jsonl(out / "claims" / "claims_full.json", claims)
    write_csv(out / "payments" / "payments_full.csv", payments)

    counts = {"customers": len(customers), "policies": len(policies),
              "claims": len(claims), "payments": len(payments)}
    return {"seed": seed, "row_counts": counts, "defects_injected": manifest}


def incremental(out: Path, n_customers: int, seed: int, day: date) -> dict:
    """New claims on `day`, plus later versions of some existing claims and policies."""
    # Rebuild the full-load state with the same seed so IDs line up.
    rng = random.Random(seed)
    fake = Faker("en_GB")
    Faker.seed(seed)
    manifest = {k: 0 for k in DEFECT_RATES}
    customers = make_customers(n_customers, fake, rng, manifest)
    policies = make_policies(customers, rng)
    claims = make_claims(policies, rng, manifest)

    rng2 = random.Random(seed + day.toordinal())
    inc_manifest = {k: 0 for k in DEFECT_RATES}
    last_id = max(int(c["claim_id"][2:]) for c in claims)
    active = [p for p in policies if p["status"] == "Active"]
    new_claims = make_claims(active, rng2, inc_manifest, start_id=last_id + 1, claim_day=day, share=0.03)

    updated_claims = []
    for c in rng2.sample(claims, k=max(1, len(claims) // 50)):
        u = dict(c)
        u["status"] = rng2.choice(["Approved", "Rejected", "Paid"])
        u["updated_at"] = ts(day, rng2)
        updated_claims.append(u)

    updated_policies = []
    for p in rng2.sample(active, k=max(1, len(active) // 40)):
        u = dict(p)
        u["annual_premium"] = round(p["annual_premium"] * rng2.uniform(1.03, 1.15), 2)
        u["updated_at"] = ts(day, rng2)
        updated_policies.append(u)

    stamp = day.strftime("%Y%m%d")
    write_jsonl(out / "claims" / f"claims_{stamp}.json", new_claims + updated_claims)
    write_csv(out / "policies" / f"policies_{stamp}.csv", updated_policies)
    return {"day": iso(day), "new_claims": len(new_claims), "updated_claims": len(updated_claims),
            "updated_policies": len(updated_policies), "defects_injected": inc_manifest}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", default="data/raw", help="output folder or Unity Catalog volume path")
    ap.add_argument("--customers", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--incremental", metavar="YYYY-MM-DD", help="write one incremental day file instead")
    args = ap.parse_args()
    out = Path(args.out)

    if args.incremental:
        result = incremental(out, args.customers, args.seed, date.fromisoformat(args.incremental))
        name = f"_manifest_{args.incremental}.json"
    else:
        result = full_load(out, args.customers, args.seed)
        name = "_manifest_full.json"

    ((out / name).write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2)))


if __name__ == "__main__":
    main()

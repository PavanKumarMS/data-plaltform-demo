#!/usr/bin/env python3
"""
Synthetic Data Generator — Near Real-Time Data Platform
========================================================
Generates three source datasets matching the interview architecture:

  1. PostgreSQL source  → users.csv, orders.csv, order_items.csv
  2. Stripe API mock     → payments.json  (NDJSON, one JSON object per line)
  3. SFTP fraud flags    → fraud_flags_YYYY-MM-DD.csv  (daily files)

Edge cases baked in for transformation demo:
  - Duplicate order rows (dedup testing)
  - NULL / malformed fields (DQ validation)
  - Late-arriving orders (out-of-order handling)
  - PII in cleartext (masking demo)
  - Split payments per order (multi-payment joins)
  - User address changes over time (SCD Type 2)
  - Corrupt fraud CSV (validator rejection)
  - Duplicate fraud file (MD5 dedup)
  - Mixed order statuses

Usage:
  python generate_data.py --users 10000 --orders 500000 --days 90
  python generate_data.py --users 50000 --orders 2000000 --days 180  # ~2M records
"""

import argparse
import csv
import hashlib
import json
import os
import random
import shutil
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

fake = Faker("en_AU")  # Australian locale
Faker.seed(42)
random.seed(42)

# ── Constants ──────────────────────────────────────────────────────────────────
ORDER_STATUSES = ["pending", "paid", "shipped", "delivered", "refunded", "cancelled"]
ORDER_STATUS_WEIGHTS = [0.05, 0.10, 0.15, 0.55, 0.10, 0.05]

PAYMENT_METHODS = ["credit_card", "debit_card", "bank_transfer", "paypal", "afterpay"]
PAYMENT_METHOD_WEIGHTS = [0.45, 0.20, 0.15, 0.12, 0.08]

PRODUCT_CATEGORIES = [
    "Electronics", "Clothing", "Home & Garden", "Sports", "Books",
    "Toys", "Health & Beauty", "Automotive", "Food & Beverage", "Office Supplies"
]

PRODUCTS = {
    "Electronics":     [("Wireless Headphones", 89.99, 249.99), ("Smart Watch", 199.99, 599.99), ("USB-C Hub", 29.99, 79.99), ("Bluetooth Speaker", 49.99, 199.99), ("Webcam HD", 59.99, 149.99)],
    "Clothing":        [("Running Shoes", 79.99, 219.99), ("Winter Jacket", 99.99, 349.99), ("Cotton T-Shirt", 19.99, 49.99), ("Denim Jeans", 49.99, 129.99), ("Wool Beanie", 14.99, 39.99)],
    "Home & Garden":   [("LED Desk Lamp", 29.99, 89.99), ("Plant Pot Set", 24.99, 59.99), ("Tool Kit", 49.99, 149.99), ("Cushion Cover", 9.99, 29.99), ("Garden Hose", 34.99, 79.99)],
    "Sports":          [("Yoga Mat", 19.99, 69.99), ("Dumbbell Set", 39.99, 149.99), ("Tennis Racket", 59.99, 199.99), ("Cycling Gloves", 14.99, 44.99), ("Swim Goggles", 12.99, 39.99)],
    "Books":           [("Tech Manual", 29.99, 69.99), ("Fiction Novel", 12.99, 24.99), ("Cookbook", 19.99, 44.99), ("Travel Guide", 14.99, 34.99), ("Biography", 16.99, 29.99)],
    "Toys":            [("Board Game", 24.99, 59.99), ("LEGO Set", 39.99, 149.99), ("Puzzle 1000pc", 14.99, 29.99), ("RC Car", 29.99, 89.99), ("Plush Toy", 9.99, 29.99)],
    "Health & Beauty": [("Sunscreen SPF50", 12.99, 29.99), ("Electric Toothbrush", 39.99, 129.99), ("Moisturiser", 14.99, 49.99), ("Hair Dryer", 29.99, 89.99), ("Vitamin Pack", 19.99, 44.99)],
    "Automotive":      [("Dash Cam", 59.99, 199.99), ("Car Phone Mount", 14.99, 39.99), ("Jump Starter", 69.99, 149.99), ("Seat Cover Set", 29.99, 79.99), ("Air Freshener 3pk", 7.99, 14.99)],
    "Food & Beverage": [("Coffee Beans 1kg", 19.99, 44.99), ("Protein Powder", 29.99, 69.99), ("Olive Oil 500ml", 9.99, 24.99), ("Tea Sampler Box", 14.99, 34.99), ("Honey Jar", 8.99, 19.99)],
    "Office Supplies":  [("Notebook Set", 9.99, 24.99), ("Ergonomic Mouse", 29.99, 79.99), ("Monitor Stand", 39.99, 99.99), ("Pen Pack", 4.99, 14.99), ("Desk Organiser", 19.99, 49.99)],
}


def progress(current, total, prefix="Progress"):
    pct = int(current / total * 100)
    bar_len = 40
    filled = int(bar_len * current // total)
    bar = "█" * filled + "░" * (bar_len - filled)
    sys.stdout.write(f"\r  {prefix}: {bar} {pct}% ({current:,}/{total:,})")
    if current == total:
        sys.stdout.write("\n")
    sys.stdout.flush()


# ══════════════════════════════════════════════════════════════════════════════
# 1. USERS
# ══════════════════════════════════════════════════════════════════════════════
def generate_users(n, output_dir):
    print(f"\n📋 Generating {n:,} users...")
    filepath = output_dir / "postgresql" / "users.csv"
    filepath.parent.mkdir(parents=True, exist_ok=True)

    users = []
    with open(filepath, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "user_id", "first_name", "last_name", "email", "phone",
            "date_of_birth", "street_address", "city", "state", "postcode",
            "country", "created_at", "updated_at"
        ])

        for i in range(n):
            user_id = f"USR-{i+1:07d}"
            first = fake.first_name()
            last = fake.last_name()

            # ~3% chance of malformed email (DQ edge case)
            if random.random() < 0.03:
                email = random.choice([
                    f"{first.lower()}@",          # missing domain
                    f"@{fake.domain_name()}",     # missing local part
                    "",                            # empty
                    "not-an-email",                # no @ symbol
                ])
            else:
                email = f"{first.lower()}.{last.lower()}@{fake.domain_name()}"

            phone = fake.phone_number()

            # ~2% chance of NULL phone (DQ edge case)
            if random.random() < 0.02:
                phone = ""

            dob = fake.date_of_birth(minimum_age=18, maximum_age=80).isoformat()
            street = fake.street_address()
            city = fake.city()
            state = fake.state_abbr() if hasattr(fake, 'state_abbr') else fake.state()
            postcode = fake.postcode()
            country = "AU"
            created_at = fake.date_time_between(start_date="-3y", end_date="-90d").isoformat()
            updated_at = created_at

            row = [user_id, first, last, email, phone, dob, street, city, state, postcode, country, created_at, updated_at]
            writer.writerow(row)
            users.append({"user_id": user_id, "created_at": created_at})

            if (i + 1) % max(1, n // 20) == 0 or i == n - 1:
                progress(i + 1, n, "Users")

    # Generate address change history for ~8% of users (SCD Type 2 demo)
    changes_file = output_dir / "postgresql" / "user_address_history.csv"
    scd_users = random.sample(users, k=int(len(users) * 0.08))
    print(f"  ↳ Generating {len(scd_users):,} address change records (SCD2 demo)...")
    with open(changes_file, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["user_id", "street_address", "city", "state", "postcode", "valid_from", "valid_to", "is_current"])
        for u in scd_users:
            created_dt = datetime.fromisoformat(u["created_at"])
            days_since = max(1, (datetime.now() - created_dt).days)
            change_dt = created_dt + timedelta(days=random.randint(1, days_since))
            change_date = change_dt.isoformat()
            # Old address
            writer.writerow([u["user_id"], fake.street_address(), fake.city(), fake.state_abbr() if hasattr(fake, 'state_abbr') else fake.state(), fake.postcode(), u["created_at"], change_date, False])
            # New address
            writer.writerow([u["user_id"], fake.street_address(), fake.city(), fake.state_abbr() if hasattr(fake, 'state_abbr') else fake.state(), fake.postcode(), change_date, "9999-12-31T23:59:59", True])

    return [u["user_id"] for u in users]


# ══════════════════════════════════════════════════════════════════════════════
# 2. ORDERS + ORDER ITEMS
# ══════════════════════════════════════════════════════════════════════════════
def generate_orders(n, user_ids, days, output_dir):
    print(f"\n🛒 Generating {n:,} orders over {days} days...")

    orders_file = output_dir / "postgresql" / "orders.csv"
    items_file = output_dir / "postgresql" / "order_items.csv"

    start_date = datetime.now() - timedelta(days=days)
    order_ids = []
    order_meta = []  # (order_id, user_id, order_date, total_amount, status)

    fo = open(orders_file, "w", newline="")
    fi = open(items_file, "w", newline="")
    orders_writer = csv.writer(fo)
    items_writer = csv.writer(fi)

    orders_writer.writerow([
        "order_id", "user_id", "order_date", "status", "total_amount",
        "shipping_address", "city", "state", "postcode", "created_at", "updated_at"
    ])
    items_writer.writerow([
        "order_item_id", "order_id", "product_name", "category",
        "quantity", "unit_price", "line_total"
    ])

    duplicate_indices = set(random.sample(range(n), k=int(n * 0.02)))  # 2% duplicates
    late_arrival_indices = set(random.sample(range(n), k=int(n * 0.03)))  # 3% late arrivals
    null_user_indices = set(random.sample(range(n), k=int(n * 0.01)))  # 1% null user_id
    orphan_user_indices = set(random.sample(range(n), k=int(n * 0.005)))  # 0.5% orphan user_id (non-existent)

    item_counter = 0

    for i in range(n):
        order_id = f"ORD-{i+1:09d}"
        user_id = random.choice(user_ids)

        # Edge case: NULL user_id
        if i in null_user_indices:
            user_id = ""

        # Edge case: orphan user_id (references a user that doesn't exist)
        if i in orphan_user_indices:
            user_id = f"USR-{random.randint(9000000, 9999999)}"  # fake user_id outside range

        # Order date: random within the date range
        order_date = start_date + timedelta(
            seconds=random.randint(0, days * 86400)
        )

        # Edge case: late-arriving (order_date is 2-5 days ago but "ingested" recently)
        if i in late_arrival_indices:
            order_date = datetime.now() - timedelta(days=random.randint(2, 5), hours=random.randint(0, 23))

        status = random.choices(ORDER_STATUSES, weights=ORDER_STATUS_WEIGHTS, k=1)[0]

        # Generate 1-5 line items per order
        num_items = random.choices([1, 2, 3, 4, 5], weights=[0.40, 0.30, 0.15, 0.10, 0.05], k=1)[0]
        total_amount = 0.0

        for j in range(num_items):
            item_counter += 1
            category = random.choice(PRODUCT_CATEGORIES)
            product_name, min_price, max_price = random.choice(PRODUCTS[category])
            quantity = random.choices([1, 2, 3], weights=[0.70, 0.20, 0.10], k=1)[0]
            unit_price = round(random.uniform(min_price, max_price), 2)
            line_total = round(unit_price * quantity, 2)
            total_amount += line_total

            items_writer.writerow([
                f"ITM-{item_counter:010d}", order_id, product_name, category,
                quantity, unit_price, line_total
            ])

        total_amount = round(total_amount, 2)
        shipping = fake.street_address()
        city = fake.city()
        state = fake.state_abbr() if hasattr(fake, 'state_abbr') else fake.state()
        postcode = fake.postcode()
        created_at = order_date.isoformat()
        updated_at = (order_date + timedelta(hours=random.randint(0, 72))).isoformat()

        row = [order_id, user_id, order_date.strftime("%Y-%m-%d %H:%M:%S"), status,
               total_amount, shipping, city, state, postcode, created_at, updated_at]
        orders_writer.writerow(row)
        order_ids.append(order_id)
        order_meta.append((order_id, user_id, order_date, total_amount, status))

        # Edge case: write duplicate row
        if i in duplicate_indices:
            orders_writer.writerow(row)

        if (i + 1) % max(1, n // 20) == 0 or i == n - 1:
            progress(i + 1, n, "Orders")

    fo.close()
    fi.close()

    # Edge case: add orphan order items (reference non-existent order_ids)
    orphan_item_count = int(item_counter * 0.003)  # 0.3% orphan items
    for _ in range(orphan_item_count):
        item_counter += 1
        fake_order_id = f"ORD-{random.randint(900000000, 999999999):09d}"  # non-existent
        category = random.choice(PRODUCT_CATEGORIES)
        product_name, min_price, max_price = random.choice(PRODUCTS[category])
        quantity = random.choices([1, 2, 3], weights=[0.70, 0.20, 0.10], k=1)[0]
        unit_price = round(random.uniform(min_price, max_price), 2)
        line_total = round(unit_price * quantity, 2)
        with open(items_file, "a", newline="") as fi_append:
            csv.writer(fi_append).writerow([
                f"ITM-{item_counter:010d}", fake_order_id, product_name, category,
                quantity, unit_price, line_total
            ])

    dup_count = len(duplicate_indices)
    late_count = len(late_arrival_indices)
    null_count = len(null_user_indices)
    orphan_count = len(orphan_user_indices)
    print(f"  ↳ Edge cases: {dup_count:,} duplicates, {late_count:,} late-arriving, "
          f"{null_count:,} null user_ids, {orphan_count:,} orphan user_ids")
    print(f"  ↳ Order items: {item_counter:,} ({orphan_item_count:,} orphan items pointing to fake orders)")

    return order_meta


# ══════════════════════════════════════════════════════════════════════════════
# 3. PAYMENTS (Stripe-style NDJSON)
# ══════════════════════════════════════════════════════════════════════════════
def generate_payments(order_meta, output_dir):
    print(f"\n💳 Generating payments ({len(order_meta):,} orders)...")

    payments_dir = output_dir / "stripe_api"
    payments_dir.mkdir(parents=True, exist_ok=True)
    filepath = payments_dir / "payments.ndjson"

    payment_count = 0
    split_count = 0

    with open(filepath, "w") as f:
        for i, (order_id, user_id, order_date, total_amount, status) in enumerate(order_meta):
            if status == "cancelled":
                continue

            # ~8% of orders have split payments (2 payment methods)
            is_split = random.random() < 0.08
            if is_split:
                split_count += 1
                split_ratio = round(random.uniform(0.3, 0.7), 2)
                amounts = [
                    round(total_amount * split_ratio, 2),
                    round(total_amount * (1 - split_ratio), 2)
                ]
                methods = random.sample(PAYMENT_METHODS, 2)
            else:
                amounts = [total_amount]
                methods = [random.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS, k=1)[0]]

            for amt, method in zip(amounts, methods):
                payment_count += 1
                charge_id = f"ch_{uuid.uuid4().hex[:24]}"
                payment_intent = f"pi_{uuid.uuid4().hex[:24]}"

                payment_ts = order_date + timedelta(seconds=random.randint(0, 300))

                payment_obj = {
                    "id": charge_id,
                    "payment_intent": payment_intent,
                    "order_id": order_id,
                    "amount": int(amt * 100),  # Stripe uses cents
                    "amount_display": amt,
                    "currency": "aud",
                    "payment_method": method,
                    "status": "succeeded" if status not in ("refunded",) else "refunded",
                    "customer_id": user_id,
                    "created": int(payment_ts.timestamp()),
                    "created_iso": payment_ts.isoformat(),
                    "metadata": {
                        "order_id": order_id,
                        "source": "web" if random.random() > 0.3 else "mobile"
                    },
                    "receipt_email": fake.email() if random.random() > 0.05 else None,
                    "risk_score": random.randint(0, 100),
                    "card_last4": f"{random.randint(1000,9999)}" if method in ("credit_card", "debit_card") else None,
                    "card_brand": random.choice(["visa", "mastercard", "amex"]) if method in ("credit_card", "debit_card") else None
                }

                f.write(json.dumps(payment_obj) + "\n")

            if (i + 1) % max(1, len(order_meta) // 20) == 0 or i == len(order_meta) - 1:
                progress(i + 1, len(order_meta), "Payments")

        # Edge case: add orphan payments (reference non-existent orders)
        orphan_pay_count = int(payment_count * 0.002)  # 0.2% orphan payments
        for _ in range(orphan_pay_count):
            payment_count += 1
            fake_order_id = f"ORD-{random.randint(900000000, 999999999):09d}"
            fake_user_id = f"USR-{random.randint(9000000, 9999999)}"
            charge_id = f"ch_{uuid.uuid4().hex[:24]}"
            payment_intent = f"pi_{uuid.uuid4().hex[:24]}"
            amt = round(random.uniform(10, 500), 2)
            method = random.choices(PAYMENT_METHODS, weights=PAYMENT_METHOD_WEIGHTS, k=1)[0]
            payment_ts = datetime.now() - timedelta(days=random.randint(0, 30))

            payment_obj = {
                "id": charge_id,
                "payment_intent": payment_intent,
                "order_id": fake_order_id,
                "amount": int(amt * 100),
                "amount_display": amt,
                "currency": "aud",
                "payment_method": method,
                "status": "succeeded",
                "customer_id": fake_user_id,
                "created": int(payment_ts.timestamp()),
                "created_iso": payment_ts.isoformat(),
                "metadata": {"order_id": fake_order_id, "source": "web"},
                "receipt_email": fake.email(),
                "risk_score": random.randint(0, 100),
                "card_last4": f"{random.randint(1000,9999)}" if method in ("credit_card", "debit_card") else None,
                "card_brand": random.choice(["visa", "mastercard", "amex"]) if method in ("credit_card", "debit_card") else None
            }
            f.write(json.dumps(payment_obj) + "\n")

    print(f"  ↳ Total payment records: {payment_count:,} "
          f"(including {split_count:,} split-payment orders, {orphan_pay_count:,} orphan payments)")


# ══════════════════════════════════════════════════════════════════════════════
# 4. FRAUD FLAGS (Daily CSVs for SFTP)
# ══════════════════════════════════════════════════════════════════════════════
def generate_fraud_flags(order_meta, days, output_dir):
    print(f"\n🚨 Generating fraud flag CSVs...")

    fraud_dir = output_dir / "sftp_fraud_flags"
    fraud_dir.mkdir(parents=True, exist_ok=True)

    start_date = datetime.now() - timedelta(days=days)
    fraud_rate = 0.025  # 2.5% of orders flagged as fraud

    # Group orders by date
    orders_by_date = {}
    for order_id, user_id, order_date, total_amount, status in order_meta:
        day_key = order_date.strftime("%Y-%m-%d")
        if day_key not in orders_by_date:
            orders_by_date[day_key] = []
        orders_by_date[day_key].append((order_id, user_id, total_amount))

    total_flags = 0
    file_count = 0

    for day_offset in range(days):
        current_date = start_date + timedelta(days=day_offset)
        day_key = current_date.strftime("%Y-%m-%d")

        if day_key not in orders_by_date:
            continue

        day_orders = orders_by_date[day_key]
        flagged = random.sample(day_orders, k=min(len(day_orders), max(1, int(len(day_orders) * fraud_rate))))

        filename = f"fraud_flags_{day_key}.csv"
        filepath = fraud_dir / filename
        file_count += 1

        with open(filepath, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow([
                "flag_id", "order_id", "user_id", "flag_type", "risk_score",
                "reason", "flagged_amount", "flagged_at", "reviewed", "reviewer_notes"
            ])

            for order_id, user_id, amount in flagged:
                total_flags += 1
                flag_type = random.choices(
                    ["velocity_check", "geo_mismatch", "amount_anomaly", "device_fingerprint", "blacklist_match"],
                    weights=[0.25, 0.20, 0.30, 0.15, 0.10], k=1
                )[0]

                reasons = {
                    "velocity_check": "Multiple orders within 5 minutes from same user",
                    "geo_mismatch": "Shipping address country differs from billing country",
                    "amount_anomaly": f"Order amount ${amount:.2f} exceeds 3x user average",
                    "device_fingerprint": "Previously flagged device ID detected",
                    "blacklist_match": "Email domain matches known fraud ring"
                }

                writer.writerow([
                    f"FLG-{uuid.uuid4().hex[:12].upper()}",
                    order_id, user_id, flag_type,
                    random.randint(65, 99),
                    reasons[flag_type],
                    amount,
                    (current_date + timedelta(hours=random.randint(6, 18))).isoformat(),
                    random.choice([True, False]),
                    "" if random.random() < 0.6 else fake.sentence(nb_words=8)
                ])

            # Edge case: add a few orphan fraud flags (for non-existent orders)
            orphan_flags_today = max(0, int(len(flagged) * 0.05))  # 5% of today's flags are orphans
            for _ in range(orphan_flags_today):
                total_flags += 1
                fake_order_id = f"ORD-{random.randint(900000000, 999999999):09d}"
                fake_user_id = f"USR-{random.randint(9000000, 9999999)}"
                flag_type = random.choices(
                    ["velocity_check", "geo_mismatch", "amount_anomaly", "device_fingerprint", "blacklist_match"],
                    weights=[0.25, 0.20, 0.30, 0.15, 0.10], k=1
                )[0]
                fake_amount = round(random.uniform(50, 2000), 2)
                writer.writerow([
                    f"FLG-{uuid.uuid4().hex[:12].upper()}",
                    fake_order_id, fake_user_id, flag_type,
                    random.randint(65, 99),
                    f"Orphan flag for non-existent order",
                    fake_amount,
                    (current_date + timedelta(hours=random.randint(6, 18))).isoformat(),
                    random.choice([True, False]),
                    ""
                ])

        if day_offset % max(1, days // 20) == 0 or day_offset == days - 1:
            progress(day_offset + 1, days, "Fraud CSVs")

    # ── Edge case: Corrupt CSV (missing columns) ──
    corrupt_file = fraud_dir / f"fraud_flags_{(datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')}_corrupt.csv"
    with open(corrupt_file, "w") as f:
        f.write("flag_id,order_id\n")  # Missing most columns
        f.write(f"FLG-CORRUPT001,ORD-000000001\n")
        f.write(f"FLG-CORRUPT002\n")  # Also missing a column value
        f.write(",,,,\n")  # Empty row
    print(f"  ↳ Corrupt test file: {corrupt_file.name}")

    # ── Edge case: Duplicate file (same MD5) ──
    if file_count >= 2:
        source_files = sorted(fraud_dir.glob("fraud_flags_2*.csv"))
        if source_files:
            original = source_files[-2]  # Pick second-to-last file
            dup_name = original.stem + "_duplicate.csv"
            shutil.copy(original, fraud_dir / dup_name)
            print(f"  ↳ Duplicate test file: {dup_name} (same content as {original.name})")

    print(f"  ↳ Total fraud flags: {total_flags:,} across {file_count:,} daily files")


# ══════════════════════════════════════════════════════════════════════════════
# 5. SUMMARY REPORT
# ══════════════════════════════════════════════════════════════════════════════
def generate_summary(output_dir, num_users, num_orders, days):
    """Generate a summary of all generated data."""
    print("\n" + "═" * 60)
    print("📊 GENERATION COMPLETE — SUMMARY")
    print("═" * 60)

    # Count files and sizes
    total_size = 0
    file_counts = {}
    for root, dirs, files in os.walk(output_dir):
        for f in files:
            fp = os.path.join(root, f)
            size = os.path.getsize(fp)
            total_size += size
            ext = os.path.splitext(f)[1]
            file_counts[ext] = file_counts.get(ext, 0) + 1

    print(f"\n  Output directory: {output_dir}")
    print(f"  Total size:       {total_size / (1024*1024):.1f} MB")
    print(f"  Files generated:  {sum(file_counts.values())}")
    for ext, count in sorted(file_counts.items()):
        print(f"    {ext:10s} → {count:,} files")

    print(f"\n  ┌─────────────────────────────────────────────────┐")
    print(f"  │ SOURCE 1: PostgreSQL (orders & users)           │")
    print(f"  │   postgresql/users.csv                          │")
    print(f"  │   postgresql/user_address_history.csv  (SCD2)   │")
    print(f"  │   postgresql/orders.csv                         │")
    print(f"  │   postgresql/order_items.csv                    │")
    print(f"  ├─────────────────────────────────────────────────┤")
    print(f"  │ SOURCE 2: Stripe API mock                       │")
    print(f"  │   stripe_api/payments.ndjson                    │")
    print(f"  ├─────────────────────────────────────────────────┤")
    print(f"  │ SOURCE 3: SFTP fraud flags                      │")
    print(f"  │   sftp_fraud_flags/fraud_flags_YYYY-MM-DD.csv   │")
    print(f"  │   + corrupt test file                           │")
    print(f"  │   + duplicate test file                         │")
    print(f"  └─────────────────────────────────────────────────┘")

    print(f"\n  Edge cases embedded:")
    print(f"    ✓ 2% duplicate order rows (dedup testing)")
    print(f"    ✓ 3% late-arriving orders (out-of-order handling)")
    print(f"    ✓ 1% NULL user_id (DQ completeness check)")
    print(f"    ✓ 0.5% orphan user_id (referential integrity — orders pointing to non-existent users)")
    print(f"    ✓ 0.3% orphan order_items (items pointing to non-existent orders)")
    print(f"    ✓ 0.2% orphan payments (payments for non-existent orders)")
    print(f"    ✓ 5% orphan fraud flags per day (flags for non-existent orders)")
    print(f"    ✓ 3% malformed emails (DQ validation)")
    print(f"    ✓ 2% NULL phone numbers (DQ validation)")
    print(f"    ✓ 8% split payments (multi-payment join testing)")
    print(f"    ✓ 8% user address changes (SCD Type 2 demo)")
    print(f"    ✓ 1 corrupt fraud CSV (validator rejection)")
    print(f"    ✓ 1 duplicate fraud CSV (MD5 dedup testing)")
    print(f"    ✓ PII in cleartext: name, email, phone, DOB, address")

    # Write a manifest file
    manifest = {
        "generated_at": datetime.now().isoformat(),
        "parameters": {"users": num_users, "orders": num_orders, "days": days},
        "total_size_mb": round(total_size / (1024*1024), 1),
        "files": file_counts,
        "edge_cases": {
            "duplicate_orders_pct": 2,
            "late_arriving_pct": 3,
            "null_user_id_pct": 1,
            "orphan_user_id_pct": 0.5,
            "orphan_order_items_pct": 0.3,
            "orphan_payments_pct": 0.2,
            "orphan_fraud_flags_pct_per_day": 5,
            "malformed_email_pct": 3,
            "split_payments_pct": 8,
            "scd2_user_changes_pct": 8,
            "corrupt_fraud_csv": True,
            "duplicate_fraud_csv": True
        }
    }
    with open(output_dir / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)


# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════
def main():
    parser = argparse.ArgumentParser(
        description="Generate synthetic data for the Near Real-Time Data Platform demo",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  Small (demo/testing):     python generate_data.py --users 1000 --orders 50000 --days 30
  Medium (interview demo):  python generate_data.py --users 10000 --orders 500000 --days 90
  Large (scale testing):    python generate_data.py --users 50000 --orders 2000000 --days 180
  XL (millions):            python generate_data.py --users 100000 --orders 5000000 --days 365
        """
    )
    parser.add_argument("--users", type=int, default=10000, help="Number of users (default: 10000)")
    parser.add_argument("--orders", type=int, default=500000, help="Number of orders (default: 500000)")
    parser.add_argument("--days", type=int, default=90, help="Days of history (default: 90)")
    parser.add_argument("--output", type=str, default="./generated_data", help="Output directory")

    args = parser.parse_args()

    output_dir = Path(args.output)
    if output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True)

    print("═" * 60)
    print("🏗️  Near Real-Time Data Platform — Synthetic Data Generator")
    print("═" * 60)
    print(f"  Users:  {args.users:,}")
    print(f"  Orders: {args.orders:,}")
    print(f"  Days:   {args.days}")
    print(f"  Output: {output_dir}")

    # Generate all sources
    user_ids = generate_users(args.users, output_dir)
    order_meta = generate_orders(args.orders, user_ids, args.days, output_dir)
    generate_payments(order_meta, output_dir)
    generate_fraud_flags(order_meta, args.days, output_dir)
    generate_summary(output_dir, args.users, args.orders, args.days)

    print(f"\n✅ Done! Data ready in: {output_dir}/")


if __name__ == "__main__":
    main()
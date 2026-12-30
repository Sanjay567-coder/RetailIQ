import sys
import csv
from datetime import datetime

reader = csv.reader(sys.stdin)

for row in reader:
    if len(row) != 8 or row[0].strip().lower() == "transaction_id":
        continue

    try:
        transaction_id = row[0].strip()
        store = row[1].strip()
        product_id = row[2].strip()
        product = row[3].strip()
        category = row[4].strip()

        quantity = int(float(row[5]))
        price = float(row[6])

        timestamp = datetime.fromisoformat(row[7].strip())

        if not all([
            transaction_id,
            store,
            product_id,
            product,
            category
        ]):
            continue

        if quantity <= 0 or price <= 0:
            continue

        revenue = round(quantity * price)

        hour = timestamp.strftime("%H")
        date = timestamp.strftime("%Y-%m-%d")

        print(f"STORE|{store}\t{revenue}")
        print(f"PRODUCT|{product}\t{quantity}")
        print(f"PRODUCT_REVENUE|{product}\t{revenue}")
        print(f"CATEGORY|{category}\t{revenue}")
        print(f"HOUR|{hour}\t{revenue}")
        print(f"DAY|{date}\t{revenue}")
        print(f"TOTAL|Revenue\t{revenue}")
        print("TOTAL|Transactions\t1")

    except (ValueError, IndexError):
        continue
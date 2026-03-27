cat > /mnt/data/process_ip_locations_simple.py << 'EOF'
import IP2Location
from pymongo import MongoClient
import json
import csv
from datetime import datetime
import time
import os
import subprocess
from tqdm import tqdm

# ================= 1. Connect to MongoDB =================
print("1. Connecting to MongoDB...")
MONGO_CONNECTION = "mongodb://admin:99999999@localhost:27017/countly?authSource=admin"
client = MongoClient(MONGO_CONNECTION)
db = client["countly"]

# ================= 2. Read unique IPs using MongoDB function and save to unique_ips.jsonl =================
UNIQUE_IPS_FILE = "/mnt/data/unique_ips.jsonl"

if not os.path.exists(UNIQUE_IPS_FILE) or os.path.getsize(UNIQUE_IPS_FILE) == 0:
    print("2. Exporting unique IPs using MongoDB aggregation → unique_ips.jsonl")

    # Create temp collection with unique IPs
    subprocess.run([
        "mongosh", "--quiet", MONGO_CONNECTION,
        "--eval", '''
            db.summary.aggregate([
                { $group: { _id: "$ip" } },
                { $project: { ip: "$_id", _id: 0 } },
                { $out: "unique_ips_temp" }
            ]);
        '''
    ], check=True)

    # Export to file
    subprocess.run([
        "mongoexport",
        f"--uri={MONGO_CONNECTION}",
        "--collection", "unique_ips_temp",
        "--type=json",
        "--out", UNIQUE_IPS_FILE
    ], check=True)

    # Clean up temp collection
    subprocess.run([
        "mongosh", "--quiet", MONGO_CONNECTION,
        "--eval", 'db.unique_ips_temp.drop();'
    ], check=True)
    print(f"   → Created {UNIQUE_IPS_FILE} ({os.path.getsize(UNIQUE_IPS_FILE) / 1024 / 1024:.1f} MB)")
else:
    print(f"2. Using existing {UNIQUE_IPS_FILE}")

# ================= 3. Use ip2location to convert IPs from unique_ips.jsonl =================
print("3. Loading IP2Location DB...")
ip2loc = IP2Location.IP2Location("/mnt/data/IP-COUNTRY-REGION-CITY.BIN", "SHARED_MEMORY")
print("   → IP2Location ready")

# ================= 4. Store results in new collection + CSV =================
TARGET_COLLECTION = "ip_locations"
ENRICHED_CSV = "/mnt/data/ip_locations.csv"

print("4. Starting enrichment and saving...")

# Open CSV (append mode)
csv_file = open(ENRICHED_CSV, 'a', newline='', encoding='utf-8')
csv_writer = csv.DictWriter(csv_file, fieldnames=[
    "ip", "country_short", "country_long", "region", "city",
    "latitude", "longitude", "zip_code", "time_zone", "processed_at"
])
if os.path.getsize(ENRICHED_CSV) == 0:
    csv_writer.writeheader()

batch = []
processed = 0
start = time.time()

with open(UNIQUE_IPS_FILE, 'r', encoding='utf-8') as f:
    total_lines = sum(1 for _ in open(UNIQUE_IPS_FILE))

    for line in tqdm(f, total=total_lines, desc="Processing IPs"):
        try:
            ip = json.loads(line.strip())["ip"]
            if not ip:
                continue

            rec = ip2loc.get_all(ip)
            if not rec or not rec.country_short:
                continue

            doc = {
                "ip": ip,
                "country_short": rec.country_short,
                "country_long": rec.country_long,
                "region": rec.region,
                "city": rec.city,
                "latitude": None,
                "longitude": None,
                "zip_code": None,
                "time_zone": None,
                "processed_at": datetime.utcnow()
            }

            csv_writer.writerow(doc)
            batch.append(doc)  # we will insert later

            if len(batch) >= 5000:
                # Bulk insert to MongoDB
                db[TARGET_COLLECTION].insert_many(batch, ordered=False)
                batch = []
                processed += 5000

        except Exception:
            continue

# Last batch
if batch:
    db[TARGET_COLLECTION].insert_many(batch, ordered=False)
    processed += len(batch)

csv_file.close()

minutes = (time.time() - start) / 60
final_count = db[TARGET_COLLECTION].count_documents({})

print("\n" + "=" * 60)
print("🎉 FINISHED STRICTLY AS PSEUDOCODE")
print(f"Processed IPs      : {processed:,}")
print(f"Time taken         : {minutes:.1f} minutes")
print(f"Final count in MongoDB : {final_count:,}")
print(f"CSV saved at       : {ENRICHED_CSV}")
print("You can stop the VM now to save money.")
print("=" * 60)
EOF
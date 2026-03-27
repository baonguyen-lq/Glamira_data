cat > /mnt/data/product_crawler.py << 'FULLCODE'
import json
import random
import time
import logging
from datetime import datetime
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, Optional

import cloudscraper
import requests
from parsel import Selector
from pymongo import MongoClient
from tenacity import retry, stop_after_attempt, wait_exponential
from tqdm import tqdm

# ================= CONFIG =================
DB_URI = "mongodb://admin:99999999@localhost:27017/countly?authSource=admin"
DB_NAME = "countly"

OUTPUT_FILE = Path("/mnt/data/product_names_and_data.jl")
CHECKPOINT_FILE = Path("/mnt/data/product_checkpoint.json")
LOG_FILE = Path("/mnt/data/product_crawler.log")

MAX_WORKERS = 8          # safe number for your VM
BATCH_SIZE = 100         # save every 100 products

# Logging
logging.basicConfig(filename=LOG_FILE, level=logging.INFO,
                    format='%(asctime)s | %(levelname)s | %(message)s')

scraper = cloudscraper.create_scraper(browser={'browser': 'chrome', 'platform': 'windows'})

# ================= 1. Get product candidates from MongoDB =================
def get_product_candidates():
    client = MongoClient(DB_URI)
    db = client[DB_NAME]

    pipeline = [
        {
            "$match": {
                "collection": {
                    "$in": [
                        "view_product_detail",
                        "select_product_option",
                        "select_product_option_quality",
                        "add_to_cart_action",
                        "product_detail_recommendation_visible",
                        "product_detail_recommendation_noticed",
                        "product_view_all_recommend_clicked"
                    ]
                }
            }
        },
        {
            "$project": {
                "product_id": {
                    "$cond": [
                        {"$ne": ["$product_id", None]},
                        "$product_id",
                        "$viewing_product_id"
                    ]
                },
                "url": {
                    "$cond": [
                        {"$ne": ["$current_url", None]},
                        "$current_url",
                        "$referrer_url"
                    ]
                },
                "timestamp": "$time_stamp"
            }
        },
        {"$match": {"product_id": {"$ne": None}, "url": {"$ne": None}}},
        {
            "$group": {
                "_id": "$product_id",
                "urls": {"$addToSet": "$url"},
                "max_ts": {"$max": "$timestamp"}
            }
        },
        {
            "$project": {
                "product_id": "$_id",
                "urls": 1,
                "max_ts": 1
            }
        },
        {"$sort": {"max_ts": -1}}
    ]

    candidates = list(db["summary"].aggregate(pipeline))
    client.close()
    return candidates

# ================= 2. Scrape one product =================
@retry(stop=stop_after_attempt(5), wait=wait_exponential(multiplier=2, min=5, max=45))
def scrape_product(url: str, product_id: str) -> Optional[Dict]:
    headers = {
        "User-Agent": random.choice([
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36",
        ]),
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.google.com/",
    }

    try:
        resp = scraper.get(url, headers=headers, timeout=15)
        resp.raise_for_status()
        sel = Selector(resp.text)

        data = {
            "product_id": product_id,
            "name": (
                sel.css("h1::text").get()
                or sel.css("title::text").get(default="").split("|")[0].strip()
            ),
            "price": sel.css(".price--current::text, .product-price::text").get(default="").strip(),
            "old_price": sel.css(".price--old::text").get(default="").strip(),
            "alloy": sel.xpath("//*[contains(text(),'Alloy') or contains(text(),'gold')]/following-sibling::*[1]/text()").get(default="").strip(),
            "stone": sel.xpath("//*[contains(text(),'Diamond') or contains(text(),'gem')]/following-sibling::*[1]/text()").get(default="").strip(),
            "breadcrumbs": " > ".join(sel.css(".breadcrumb a::text").getall()),
            "image_urls": sel.css("img::attr(src)").getall()[:8],
            "url": url,
            "crawled_at": datetime.utcnow().isoformat(),
            "status": resp.status_code
        }
        return data
    except Exception as e:
        logging.error(f"Failed {product_id} | {url} | {type(e).__name__}")
        raise

# ================= Main =================
def main():
    candidates = get_product_candidates()
    print(f"Found {len(candidates)} distinct products to crawl")

    # Load checkpoint
    checkpoint = {}
    if CHECKPOINT_FILE.exists():
        checkpoint = json.loads(CHECKPOINT_FILE.read_text())

    results = []
    start_time = time.time()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_pid = {}
        for item in candidates:
            pid = str(item["_id"])
            if pid in checkpoint:
                continue
            urls = item.get("urls", [])
            url = next((u for u in urls if "product" in u.lower() or "detail" in u.lower()), urls[0])

            future = executor.submit(scrape_product, url, pid)
            future_to_pid[future] = (pid, url)

        for future in tqdm(as_completed(future_to_pid), total=len(future_to_pid), desc="Crawling"):
            pid, url = future_to_pid[future]
            try:
                data = future.result()
                if data:
                    results.append(data)
                    checkpoint[pid] = {"status": "success", "url": url}
            except Exception as e:
                checkpoint[pid] = {"status": "failed", "url": url, "error": str(e)}

            # Batch save
            if len(results) >= BATCH_SIZE:
                with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
                    for r in results:
                        f.write(json.dumps(r, ensure_ascii=False) + "\n")
                results.clear()

                CHECKPOINT_FILE.write_text(json.dumps(checkpoint, indent=2))

    # Final save
    if results:
        with open(OUTPUT_FILE, "a", encoding="utf-8") as f:
            for r in results:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")

    total_min = (time.time() - start_time) / 60
    print("\n" + "="*70)
    print("🎉 PRODUCT CRAWLER FINISHED!")
    print(f"Total products crawled : {len(checkpoint)}")
    print(f"Time taken             : {total_min:.1f} minutes")
    print(f"Results saved to       : {OUTPUT_FILE}")
    print("="*70)

if __name__ == "__main__":
    main()
FULLCODE

db.summary.aggregate([
  { $match: { product_id: { $ne: null, $ne: "" } } },
  { $group: { _id: "$product_id" } },
  { $count: "total_distinct_products" }
]);

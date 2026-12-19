"""Synthetic transactions. Labels are available only for historical training."""
import argparse, hashlib, math, os, random, time, uuid
from datetime import datetime, timedelta, timezone

CHANNELS = ("CARD", "WEB", "ATM", "MOBILE")
COUNTRIES = ("MA", "FR", "ES", "AE", "GB")
FIELDS = ("tx_id", "account_token", "event_time", "amount", "currency", "channel",
          "country", "avg_amount", "tx_count_1h", "distance_km", "new_device",
          "is_international", "is_fraud")

def generate(rng, event_time, labeled=False, scenario="random", tx_id=None):
    avg = rng.uniform(70, 2200)
    fraud = rng.random() < .035 if scenario == "random" else scenario == "fraud"
    amount = avg * rng.lognormvariate(1.0 if fraud else -.25, .85)
    count = rng.randint(3, 15) if fraud else rng.randint(0, 7)
    distance = rng.expovariate(1 / (430 if fraud else 90))
    new = int(rng.random() < (.65 if fraud else .12))
    international = int(rng.random() < (.50 if fraud else .14))
    # Overlapping distributions prevent a trivial hard-coded label rule.
    return (tx_id or str(uuid.uuid4()), hashlib.sha256(f"demo-{rng.randrange(10000)}".encode()).hexdigest()[:24],
            event_time.isoformat(), round(amount,2), "MAD", rng.choice(CHANNELS),
            rng.choice(COUNTRIES[1:]) if international else "MA", round(avg,2),
            count, round(distance,2), new, international, int(fraud) if labeled else None)

def connection(read_only=False):
    import psycopg2
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST","localhost"),
        port=int(os.getenv("POSTGRES_PORT","5432")), dbname="bank",
        user="analyst" if read_only else os.getenv("BANK_DB_USER","fraud"),
        password=os.getenv("ANALYST_PASSWORD","fraud_demo_read") if read_only else os.getenv("POSTGRES_PASSWORD","fraud_demo_admin"))

def insert(rows):
    from psycopg2.extras import execute_values
    with connection() as conn, conn.cursor() as cur:
        execute_values(cur, "INSERT INTO transactions ("+",".join(FIELDS)+") VALUES %s ON CONFLICT (tx_id) DO NOTHING", rows, page_size=500)

def seed(count):
    rng = random.Random(42)
    start = datetime(2025,1,1,tzinfo=timezone.utc)
    for offset in range(0,count,1000):
        insert([generate(rng,start+timedelta(seconds=i*20),True,tx_id=f"hist-{i:08d}") for i in range(offset,min(offset+1000,count))])
    print(f"{count} historical IDs seeded (idempotent inserts).", flush=True)

def main():
    p=argparse.ArgumentParser()
    p.add_argument("mode",choices=["seed","live","fraud","bad"])
    p.add_argument("--count",type=int,default=None)
    p.add_argument("--rate",type=float,default=2)
    args=p.parse_args()
    if args.mode=="seed": seed(args.count or int(os.getenv("HISTORICAL_COUNT","50000"))); return
    rng=random.Random()
    total=args.count if args.count is not None else 40
    for _ in range(total):
        row=generate(rng,datetime.now(timezone.utc),False,"fraud" if args.mode=="fraud" else "random")
        if args.mode=="bad": row=tuple(-100.0 if i==3 else x for i,x in enumerate(row))
        insert([row]); print(f"Transaction {row[0]} amount={row[3]} MAD",flush=True)
        time.sleep(1/max(args.rate,.1))
if __name__=="__main__": main()

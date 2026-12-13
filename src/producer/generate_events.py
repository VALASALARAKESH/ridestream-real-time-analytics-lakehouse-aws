import argparse, json, random, uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

LOCATIONS = {"Manhattan": ["Midtown", "Harlem"], "Brooklyn": ["DUMBO", "Park Slope"], "Queens": ["Astoria", "Flushing"]}
def generate(count, seed=42):
    rng = random.Random(seed)
    for _ in range(count):
        pickup, dropoff = rng.choice(list(LOCATIONS)), rng.choice(list(LOCATIONS))
        distance = round(rng.uniform(.5,25),2)
        fare = round(distance*2.5+5,2)
        tip = round(fare*.15,2)
        tolls = rng.choice([0, 3.5, 5.0])
        now = datetime.now(timezone.utc)
        start = now - timedelta(minutes=rng.randint(5,90))
        yield {"trip_id": str(uuid.uuid4()), "vendor_id": rng.choice([1,2]),
               "pickup_datetime": start.isoformat(), "dropoff_datetime": now.isoformat(),
               "passenger_count": rng.randint(1,4), "trip_distance": distance,
               "pickup_borough": pickup, "pickup_location": rng.choice(LOCATIONS[pickup]),
               "dropoff_borough": dropoff, "dropoff_location": rng.choice(LOCATIONS[dropoff]),
               "fare_amount": fare, "tip_amount": tip, "tolls_amount": tolls,
               "total_amount": float(Decimal(str(fare))+Decimal(str(tip))+Decimal(str(tolls))),
               "payment_type": rng.choice(["Cash", "Credit card"]), "event_time": now.isoformat()}

def main():
    p=argparse.ArgumentParser();p.add_argument('--count',type=int,default=100);p.add_argument('--output',default='data/rides.jsonl');a=p.parse_args()
    if a.count < 1: p.error('count must be positive')
    dest=Path(a.output);dest.parent.mkdir(parents=True,exist_ok=True)
    with dest.open('w') as f:
        for event in generate(a.count): f.write(json.dumps(event)+'\n')
    print(f'Wrote {a.count} synthetic trips to {dest}')
if __name__=='__main__': main()

"""Generate SYNTHETIC suppliers, shipments and shipment events and land them in Bronze.

Run from the project root:
    python -m data_sources.synthetic_generators.generate_synthetic [n_shipments]

Everything produced here is synthetic demonstration data (is_synthetic / is_simulated = True).
"""
import math
import random
import sys
from datetime import datetime, timedelta, timezone

from faker import Faker

from data_sources.common.bronze import upload_raw_batch
from data_sources.common.commodities import COMMODITIES
from data_sources.common.ports import PORTS

SEED = 42
NOW = datetime.now(timezone.utc).replace(microsecond=0)
PORT_BY_ID = {p["port_id"]: p for p in PORTS}
COMM_BY_ID = {c["commodity_id"]: c for c in COMMODITIES}
fake = Faker()


def haversine_km(lat1, lon1, lat2, lon2):
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def make_suppliers(n=40):
    suppliers = []
    for i in range(1, n + 1):
        total = random.randint(20, 400)
        late_rate = random.uniform(0.03, 0.35)
        delayed = int(total * late_rate)
        completed = total - random.randint(0, max(1, int(total * 0.05)))
        score = max(0.0, min(100.0, 100 - late_rate * 180 + random.uniform(-5, 5)))
        suppliers.append({
            "supplier_id": f"SUP{i:03d}",
            "supplier_name": fake.company(),
            "country": fake.country(),
            "commodity_category": random.choice(["Energy", "Metals"]),
            "total_orders": total,
            "completed_orders": completed,
            "delayed_orders": delayed,
            "avg_delivery_days": round(random.uniform(5, 35), 1),
            "contract_value": round(random.uniform(1e6, 8e7), 2),
            "supplier_performance_score": round(score, 2),
            "is_synthetic": True,
        })
    return suppliers


def _position(origin, dest, frac):
    frac = max(0.0, min(1.0, frac))
    lat = origin["latitude"] + (dest["latitude"] - origin["latitude"]) * frac
    lon = origin["longitude"] + (dest["longitude"] - origin["longitude"]) * frac
    return round(lat, 4), round(lon, 4)


def build_shipment(idx, suppliers, forced=None):
    forced = forced or {}
    sid = f"SH{idx:03d}"
    supplier = forced.get("supplier") or random.choice(suppliers)
    commodity = forced.get("commodity") or random.choice(COMMODITIES)
    if forced.get("origin"):
        origin, dest = forced["origin"], forced["dest"]
    else:
        origin, dest = random.sample(PORTS, 2)

    gc_km = haversine_km(origin["latitude"], origin["longitude"], dest["latitude"], dest["longitude"])
    sea_km = round(gc_km * 1.3, 1)
    speed = round(random.uniform(11, 16), 1)
    transit_h = sea_km / (speed * 1.852)

    departure = forced.get("departure") or (NOW - timedelta(days=random.uniform(-10, 150)))
    departure = departure.replace(microsecond=0)
    expected = (forced.get("expected") or (departure + timedelta(hours=transit_h + 12))).replace(microsecond=0)

    late_rate = supplier["delayed_orders"] / supplier["total_orders"]
    p_delay = min(0.85, 0.10 + 0.6 * late_rate + (0.08 if sea_km > 9000 else 0))
    if "delay_hours" in forced:
        delay_h = forced["delay_hours"]
    elif random.random() < p_delay:
        delay_h = round(6 + random.expovariate(1 / 36), 1)
    else:
        delay_h = round(random.uniform(-12, 2), 1)
    actual_eta = expected + timedelta(hours=delay_h)

    actual = None
    if departure > NOW:
        status = random.choice(["Scheduled", "Loading"])
    elif actual_eta <= NOW:
        status, actual = "Delivered", actual_eta
    elif actual_eta - NOW <= timedelta(hours=12):
        status = "At Port"
    elif NOW > expected:
        status = "Delayed"
    else:
        status = "In Transit"
    if not forced and random.random() < 0.02:
        status, actual = "Cancelled", None

    quantity = forced.get("quantity") or round(random.uniform(5000, 60000), 2)
    price = commodity["synthetic_usd_per_tonne"]
    cargo_value = forced.get("cargo_value") or round(quantity * price * random.uniform(0.9, 1.1), 2)

    ship = {
        "shipment_id": sid,
        "vessel_id": f"VES{random.randint(1, 60):03d}",
        "commodity_id": commodity["commodity_id"],
        "supplier_id": supplier["supplier_id"],
        "origin_port_id": origin["port_id"],
        "destination_port_id": dest["port_id"],
        "quantity": quantity,
        "quantity_unit": "tonne",
        "cargo_value": cargo_value,
        "currency": "USD",
        "departure_date": departure,
        "expected_arrival_date": expected,
        "actual_arrival_date": actual,
        "status": status,
        "distance_km": sea_km,
        "vessel_speed_knots": speed,
        "transportation_cost": round(sea_km * quantity * 0.0015, 2),
        "delay_hours": delay_h if status == "Delivered" else None,
        "is_synthetic": True,
    }

    events = []

    def ev(t, typ, lat, lon, desc):
        events.append({"shipment_id": sid, "event_type": typ, "event_timestamp": t,
                       "latitude": lat, "longitude": lon, "description": desc,
                       "is_simulated": True})

    olat, olon = origin["latitude"], origin["longitude"]
    dlat, dlon = dest["latitude"], dest["longitude"]
    if status == "Cancelled":
        ev(NOW - timedelta(hours=random.randint(1, 48)), "Cancelled", olat, olon, "Shipment cancelled")
    elif status == "Loading":
        ev(NOW - timedelta(hours=2), "Loading", olat, olon, "Loading started at origin")
    elif status != "Scheduled":
        ev(departure - timedelta(hours=12), "Loading", olat, olon, "Loading started at origin")
        ev(departure, "Departed", olat, olon, "Vessel departed origin port")
        span = actual_eta - departure
        for k in range(1, 5):
            t = (departure + span * k / 5).replace(microsecond=0)
            if t <= NOW:
                lat, lon = _position(origin, dest, k / 5)
                ev(t, "Position Update", lat, lon, "Simulated vessel position")
        if delay_h > 0 and expected <= NOW:
            frac = (expected - departure) / span
            lat, lon = _position(origin, dest, frac)
            ev(expected, "Delay Flagged", lat, lon, "Vessel behind expected schedule")
        if status == "At Port":
            ev(NOW - timedelta(hours=1), "At Port", dlat, dlon, "Vessel waiting at destination port")
        if status == "Delivered":
            ev(actual, "Arrived", dlat, dlon, "Arrived at destination port")
            if actual + timedelta(hours=6) <= NOW:
                ev(actual + timedelta(hours=6), "Delivered", dlat, dlon, "Cargo delivered")
    return ship, events


def build_dataset(n_shipments=500):
    random.seed(SEED)
    Faker.seed(SEED)
    suppliers = make_suppliers(40)
    sup12 = next(s for s in suppliers if s["supplier_id"] == "SUP012")
    shipments, events = [], []
    for i in range(1, n_shipments + 1):
        forced = None
        if i == 3:  # demo shipment SH003 (LNG, Ras Laffan -> Dahej)
            forced = {
                "supplier": sup12, "commodity": COMM_BY_ID["LNG"],
                "origin": PORT_BY_ID["QARLF"], "dest": PORT_BY_ID["INDAH"],
                "departure": NOW - timedelta(days=4), "expected": NOW + timedelta(days=1),
                "delay_hours": 72.0, "quantity": 5333.33, "cargo_value": 2400000.0,
            }
        ship, evs = build_shipment(i, suppliers, forced)
        shipments.append(ship)
        events.extend(evs)
    return {"suppliers": suppliers, "ports": PORTS, "shipments": shipments, "shipment_events": events}


def _clean(rec):
    return {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in rec.items()}


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 500
    data = build_dataset(n)
    for dataset in ("suppliers", "ports", "shipments", "shipment_events"):
        records = [_clean(r) for r in data[dataset]]
        manifest = upload_raw_batch(dataset, "synthetic-generator", records,
                                    source_ref=f"seed={SEED}", record_count=len(records))
        print(f"{dataset:16} {len(records):6} records -> {manifest['data_key']}")


if __name__ == "__main__":
    main()

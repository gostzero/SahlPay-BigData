import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

CITIES = ["Rabat", "Casablanca", "Marrakech", "Tanger", "Fès", "Agadir"]
CATEGORIES = ["épicerie", "carburant", "télécom", "restauration", "pharmacie", "e-commerce"]
CHANNELS = ["QR", "APP", "USSD"]
STATUSES = ["COMPLETED", "COMPLETED", "COMPLETED", "COMPLETED", "REJECTED", "INITIATED", "AUTHORIZED", "REVERSED"]

CITY_COORDS = {
    "Rabat": (34.0209, -6.8416),
    "Casablanca": (33.5731, -7.5898),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
    "Fès": (34.0181, -5.0078),
    "Agadir": (30.4278, -9.5981),
}


def ensure_merchants_300(filepath="merchants.json"):
    merchants = []
    for i in range(1, 301):
        city = random.choice(CITIES)
        cat = random.choice(CATEGORIES)
        base_lat, base_lon = CITY_COORDS[city]
        merchants.append({
            "merchant_id": f"M-{i:03d}",
            "name": f"Commercant {cat.capitalize()} {city} #{i:03d}",
            "city": city,
            "category": cat,
            "latitude": round(base_lat + random.uniform(-0.03, 0.03), 6),
            "longitude": round(base_lon + random.uniform(-0.03, 0.03), 6),
        })
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(merchants, f, ensure_ascii=False, indent=2)
    print(f"[OK] {filepath} généré avec {len(merchants)} marchands.")


def generate_stream(n_events=None):
    recent = []
    idx = 1
    while n_events is None or idx <= n_events:
        # ~2% de doublons (même tx_id et même status)
        if recent and random.random() < 0.02:
            yield dict(random.choice(recent))
            idx += 1
            continue

        tx_type = "P2M" if random.random() < 0.65 else "P2P"
        payer = f"W-{random.randint(10000, 11500)}"
        payee = f"M-{random.randint(1, 300):03d}" if tx_type == "P2M" else f"W-{random.randint(10000, 11500)}"
        device = f"D-{random.randint(100000, 999999):06x}"

        # Injection scénarios suspects (appareil partagé, cycle A->B->C->A, compte collecteur)
        r_fraud = random.random()
        if r_fraud < 0.01:
            device = "D-shared01"  # appareil partagé
        elif r_fraud < 0.02:
            tx_type = "P2P"
            cycle = [("W-99001", "W-99002"), ("W-99002", "W-99003"), ("W-99003", "W-99001")]
            payer, payee = random.choice(cycle)
        elif r_fraud < 0.03:
            tx_type = "P2P"
            payee = "W-88888"  # compte collecteur

        now = datetime.now(timezone.utc)
        # ~5% d'événements en retard (jusqu'à 15 min)
        if random.random() < 0.05:
            event_dt = now - timedelta(minutes=random.randint(6, 15))
        else:
            event_dt = now - timedelta(seconds=random.randint(0, 120))

        # Distribution réaliste : micro (<50), standard (50-2000), élevé (>2000)
        r_amt = random.random()
        if r_amt < 0.25:
            amount = round(random.uniform(5.0, 49.9), 2)
        elif r_amt < 0.90:
            amount = round(random.uniform(50.0, 2000.0), 2)
        else:
            amount = round(random.uniform(2001.0, 8500.0), 2)

        tx = {
            "tx_id": f"TX-{idx:08d}",
            "type": tx_type,
            "payer_wallet": payer,
            "payee_id": payee,
            "device_id": device,
            "city": random.choice(CITIES),
            "channel": random.choice(CHANNELS),
            "status": random.choice(STATUSES),
            "amount_mad": amount,
            "event_time": event_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

        recent.append(tx)
        if len(recent) > 50:
            recent.pop(0)

        yield tx
        idx += 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--rate", type=int, default=20)
    args = parser.parse_args()

    ensure_merchants_300("merchants.json")

    if args.mode == "file":
        out_path = "transactions_history.jsonl"
        with open(out_path, "w", encoding="utf-8") as f:
            for tx in generate_stream(args.n):
                f.write(json.dumps(tx, ensure_ascii=False) + "\n")
        print(f"[OK] {out_path} généré avec {args.n} transactions.")
    else:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers="localhost:9092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
        print(f"Envoi vers Kafka à {args.rate} msg/s (Ctrl+C pour arrêter)...")
        try:
            for tx in generate_stream():
                producer.send("transactions", key=tx["city"], value=tx)
                time.sleep(1.0 / args.rate)
        except KeyboardInterrupt:
            pass
        finally:
            producer.flush()
            producer.close()
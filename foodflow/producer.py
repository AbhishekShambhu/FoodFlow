"""Simulates the FoodFlow app and sends order events to Kafka.

Each order goes through: order_placed -> restaurant_accepted -> rider_picked_up -> order_delivered
(or order_cancelled). To make the pipeline handle real-world problems, the producer also:
  * sends some events twice (duplicates), and
  * holds some events back and sends them later (late-arriving events).

The app clock is simulated: by default one tick = one minute of app time, so a full
delivery takes about 30-50 ticks instead of 30-50 real minutes.

Run:  python -m foodflow.producer --ticks 300
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

from foodflow import config
from foodflow.seed_postgres import connect

DUPLICATE_RATE = 0.03
LATE_RATE = 0.05
CANCEL_RATE = 0.08


def load_reference():
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT restaurant_id, avg_prep_minutes FROM restaurants")
        restaurants = cur.fetchall()
        cur.execute("SELECT customer_id, phone, email, zip_code FROM customers")
        customers = cur.fetchall()
    if not restaurants or not customers:
        raise SystemExit("No reference data found. Run:  python -m foodflow.seed_postgres")
    return restaurants, customers


class OrderSimulator:
    def __init__(self, restaurants, customers, rng: random.Random, start: datetime):
        self.restaurants = restaurants
        self.customers = customers
        self.rng = rng
        self.clock = start
        self.active = {}  # order_id -> state

    def _event(self, order, event_type, **extra):
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "order_id": order["order_id"],
            "customer_id": order["customer_id"],
            "restaurant_id": order["restaurant_id"],
            "rider_id": order.get("rider_id"),
            "event_time": self.clock.isoformat(),
            "amount": order["amount"],
            "items_count": order["items_count"],
            "customer_phone": order["customer_phone"],
            "customer_email": order["customer_email"],
            "delivery_zip": order["delivery_zip"],
            **extra,
        }

    def new_order(self):
        restaurant_id, prep = self.rng.choice(self.restaurants)
        customer_id, phone, email, zip_code = self.rng.choice(self.customers)
        order = {
            "order_id": f"O{uuid.uuid4().hex[:10].upper()}",
            "customer_id": customer_id,
            "restaurant_id": restaurant_id,
            "amount": round(self.rng.uniform(12, 85), 2),
            "items_count": self.rng.randint(1, 6),
            "customer_phone": phone,
            "customer_email": email,
            "delivery_zip": zip_code,
            "status": "order_placed",
            # minutes until the next step happens
            "next_in": self.rng.randint(1, 4),
            "prep": prep,
        }
        self.active[order["order_id"]] = order
        return self._event(order, "order_placed")

    def advance(self, order):
        """Moves an order to its next step and returns the event, or None if it is not due yet."""
        order["next_in"] -= 1
        if order["next_in"] > 0:
            return None
        status = order["status"]
        if status == "order_placed":
            if self.rng.random() < CANCEL_RATE:
                order["status"] = "order_cancelled"
            else:
                order["status"] = "restaurant_accepted"
                order["next_in"] = order["prep"] + self.rng.randint(-3, 8)
        elif status == "restaurant_accepted":
            order["status"] = "rider_picked_up"
            order["rider_id"] = f"D{self.rng.randint(1, config.NUM_RIDERS):03d}"
            order["next_in"] = self.rng.randint(8, 25)
        elif status == "rider_picked_up":
            order["status"] = "order_delivered"
        event = self._event(order, order["status"])
        if order["status"] in ("order_delivered", "order_cancelled"):
            del self.active[order["order_id"]]
        return event

    def tick(self, new_order_prob: float):
        self.clock += timedelta(minutes=1)
        events = []
        if self.rng.random() < new_order_prob:
            events.append(self.new_order())
        for order in list(self.active.values()):
            event = self.advance(order)
            if event:
                events.append(event)
        return events


def main():
    parser = argparse.ArgumentParser(description="Send simulated FoodFlow order events to Kafka.")
    parser.add_argument("--ticks", type=int, default=300, help="Number of simulated minutes to run (0 = forever).")
    parser.add_argument("--sleep", type=float, default=0.2, help="Real seconds to wait between ticks.")
    parser.add_argument("--orders-per-tick", type=float, default=0.8, help="Chance of a new order each tick.")
    parser.add_argument("--seed", type=int, default=None, help="Random seed for repeatable runs.")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    restaurants, customers = load_reference()
    start = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(minutes=args.ticks or 60)
    sim = OrderSimulator(restaurants, customers, rng, start)

    producer = KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )

    held_back = []  # (release_tick, event)
    sent = duplicates = late = 0
    tick = 0
    try:
        while args.ticks == 0 or tick < args.ticks:
            tick += 1
            to_send = sim.tick(args.orders_per_tick)

            # Release late events whose delay is over
            due = [e for t, e in held_back if t <= tick]
            held_back = [(t, e) for t, e in held_back if t > tick]

            for event in to_send:
                if rng.random() < LATE_RATE:
                    held_back.append((tick + rng.randint(5, 20), event))
                    continue
                due.append(event)

            for event in due:
                event["sent_at"] = sim.clock.isoformat()
                producer.send(config.KAFKA_TOPIC, key=event["order_id"], value=event)
                sent += 1
                if event["sent_at"] != event["event_time"]:
                    late += 1
                if rng.random() < DUPLICATE_RATE:
                    producer.send(config.KAFKA_TOPIC, key=event["order_id"], value=event)
                    duplicates += 1

            if tick % 50 == 0:
                print(f"tick {tick}: sent {sent} events ({duplicates} duplicates, {late} late), "
                      f"{len(sim.active)} orders in progress")
            time.sleep(args.sleep)
    except KeyboardInterrupt:
        print("Stopping...")
    finally:
        # Send anything still held back so no event is lost
        for _, event in held_back:
            event["sent_at"] = sim.clock.isoformat()
            producer.send(config.KAFKA_TOPIC, key=event["order_id"], value=event)
            sent += 1
            late += 1
        producer.flush()
        producer.close()
    print(f"Done: sent {sent} events to '{config.KAFKA_TOPIC}' ({duplicates} duplicates, {late} late).")


if __name__ == "__main__":
    main()

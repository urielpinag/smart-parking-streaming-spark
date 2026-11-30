"""
Smart Parking Event Producer
============================
Stateful simulator that generates coherent vehicle ENTRY and EXIT events
for 5 Guadalajara smart parking lots and publishes JSON messages to Apache Kafka.
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


def load_env_file() -> None:
    """Load .env with python-dotenv if available, otherwise parse key=value pairs directly."""
    env_path = Path(__file__).resolve().parent.parent / ".env"
    try:
        from dotenv import load_dotenv
        load_dotenv(dotenv_path=env_path)
    except ImportError:
        if env_path.is_file():
            for raw_line in env_path.read_text(encoding="utf-8").splitlines():
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


load_env_file()

PARKING_LOTS = {
    "LOT-01": {"name": "Centro Historico Express", "capacity": 22, "hourly_rate": 28.00},
    "LOT-02": {"name": "Andares Smart Deck", "capacity": 25, "hourly_rate": 45.00},
    "LOT-03": {"name": "Aeropuerto GDL FastPark", "capacity": 30, "hourly_rate": 55.00},
    "LOT-04": {"name": "ITESO Campus Sur", "capacity": 18, "hourly_rate": 20.00},
    "LOT-05": {"name": "Expo Guadalajara Hub", "capacity": 24, "hourly_rate": 35.00},
}

VEHICLE_TYPES = ["SEDAN", "SUV", "EV", "MOTORCYCLE", "DISABLED"]
VEHICLE_WEIGHTS = [0.45, 0.25, 0.15, 0.10, 0.05]

GATES = ["GATE-N1", "GATE-N2", "GATE-S1", "GATE-E1"]
PAYMENT_METHODS = ["APP", "RFID_TAG", "CARD", "CASH"]
PAYMENT_WEIGHTS = [0.40, 0.25, 0.25, 0.10]
PLATE_PREFIXES = ["JAL", "GDL", "ZAP", "MXJ"]


class SmartParkingSimulator:
    """Stateful parking simulator maintaining active vehicle sessions per lot."""

    def __init__(self, malformed_rate: float = 0.03):
        self.malformed_rate = malformed_rate
        self.active_sessions: dict[str, list[dict]] = {
            lot_id: [] for lot_id in PARKING_LOTS
        }
        self.step_count = 0

    @staticmethod
    def _random_plate() -> str:
        prefix = random.choice(PLATE_PREFIXES)
        digits = random.randint(100, 999)
        suffix = random.choice("ABCDEFGHJKLMNPRSTUVWXYZ")
        return f"{prefix}-{digits}-{suffix}"

    def _choose_action(self, lot_id: str) -> str:
        active_count = len(self.active_sessions[lot_id])
        capacity = PARKING_LOTS[lot_id]["capacity"]

        if active_count == 0:
            return "ENTRY"
        if active_count >= capacity:
            return "EXIT"

        occupancy_ratio = active_count / capacity
        # Rush-wave bias during initial ramp-up or periodic peaks
        in_rush_wave = (self.step_count % 40) < 25
        if occupancy_ratio < 0.75 and in_rush_wave:
            entry_prob = 0.78
        elif occupancy_ratio < 0.90:
            entry_prob = 0.58
        else:
            entry_prob = 0.30

        return "ENTRY" if random.random() < entry_prob else "EXIT"

    def _generate_malformed_event(self) -> dict:
        """Inject controlled bad records to demonstrate Spark quality filtering."""
        lot_id = random.choice(list(PARKING_LOTS.keys()))
        fault_type = random.choice(["null_lot", "negative_fee"])

        event = {
            "event_id": f"evt-{uuid.uuid4()}",
            "lot_id": None if fault_type == "null_lot" else lot_id,
            "vehicle_plate": self._random_plate(),
            "vehicle_type": random.choice(VEHICLE_TYPES),
            "action": "EXIT",
            "gate_id": random.choice(GATES),
            "payment_method": "CARD",
            "duration_mins": 45,
            "base_fee_mxn": -25.00 if fault_type == "negative_fee" else 20.00,
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S"),
        }
        return event

    def generate_event(self) -> tuple[str | None, dict, bool]:
        """Return (kafka_key, event_payload, is_malformed)."""
        self.step_count += 1

        if random.random() < self.malformed_rate:
            bad_event = self._generate_malformed_event()
            return bad_event["lot_id"], bad_event, True

        lot_id = random.choice(list(PARKING_LOTS.keys()))
        lot_cfg = PARKING_LOTS[lot_id]
        action = self._choose_action(lot_id)
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

        if action == "ENTRY":
            vehicle_type = random.choices(VEHICLE_TYPES, weights=VEHICLE_WEIGHTS, k=1)[0]
            plate = self._random_plate()
            session = {"vehicle_plate": plate, "vehicle_type": vehicle_type}
            self.active_sessions[lot_id].append(session)

            event = {
                "event_id": f"evt-{uuid.uuid4()}",
                "lot_id": lot_id,
                "vehicle_plate": plate,
                "vehicle_type": vehicle_type,
                "action": "ENTRY",
                "gate_id": random.choice(GATES),
                "payment_method": None,
                "duration_mins": None,
                "base_fee_mxn": 0.0,
                "event_time": now_str,
            }
            return lot_id, event, False

        # EXIT: pop an active vehicle from this lot
        idx = random.randrange(len(self.active_sessions[lot_id]))
        session = self.active_sessions[lot_id].pop(idx)

        is_overstay = random.random() < 0.14
        duration_mins = (
            random.randint(245, 420) if is_overstay else random.randint(15, 220)
        )
        base_fee_mxn = round((duration_mins / 60.0) * lot_cfg["hourly_rate"], 2)
        payment_method = random.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=1)[0]

        event = {
            "event_id": f"evt-{uuid.uuid4()}",
            "lot_id": lot_id,
            "vehicle_plate": session["vehicle_plate"],
            "vehicle_type": session["vehicle_type"],
            "action": "EXIT",
            "gate_id": random.choice(GATES),
            "payment_method": payment_method,
            "duration_mins": duration_mins,
            "base_fee_mxn": base_fee_mxn,
            "event_time": now_str,
        }
        return lot_id, event, False


def run_producer(args: argparse.Namespace) -> None:
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )

    simulator = SmartParkingSimulator(malformed_rate=args.malformed_rate)

    print("=" * 68)
    print("Smart Parking Kafka Producer")
    print(f"  Broker         : {args.broker}")
    print(f"  Topic          : {args.topic}")
    print(f"  Records        : {'unlimited' if args.records == 0 else args.records}")
    print(f"  Delay range    : {args.delay_min:.2f}s - {args.delay_max:.2f}s")
    print(f"  Malformed rate : {args.malformed_rate * 100:.1f}%")
    print("=" * 68)

    sent_count = 0
    try:
        while args.records == 0 or sent_count < args.records:
            key, event, is_malformed = simulator.generate_event()
            producer.send(args.topic, key=key, value=event)
            producer.flush()

            sent_count += 1
            tag = "[MALFORMED]" if is_malformed else "[VALID]    "
            dur_str = f"{event['duration_mins']}m" if event["duration_mins"] is not None else "-"
            print(
                f"[{sent_count:04d}] {tag} key={str(key):6s} | "
                f"{event['action']:5s} | {event['vehicle_type']:10s} | "
                f"plate={event['vehicle_plate']} | dur={dur_str:>5s} | "
                f"fee=${event['base_fee_mxn']:.2f}"
            )

            if args.records != 0 and sent_count >= args.records:
                break

            time.sleep(random.uniform(args.delay_min, args.delay_max))

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")
    finally:
        producer.close()
        print(f"Producer closed cleanly. Total messages sent: {sent_count}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Smart Parking stateful event producer for Apache Kafka."
    )
    parser.add_argument(
        "--broker",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9093"),
        help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS or kafka:9093).",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "smart-parking-events"),
        help="Kafka topic name (default: smart-parking-events).",
    )
    parser.add_argument(
        "--records",
        type=int,
        default=0,
        help="Number of records to emit; 0 runs until Ctrl+C (default: 0).",
    )
    parser.add_argument(
        "--delay-min",
        type=float,
        default=0.4,
        help="Minimum delay in seconds between events (default: 0.4).",
    )
    parser.add_argument(
        "--delay-max",
        type=float,
        default=1.2,
        help="Maximum delay in seconds between events (default: 1.2).",
    )
    parser.add_argument(
        "--malformed-rate",
        type=float,
        default=0.03,
        help="Fraction of intentionally malformed events for quality testing (default: 0.03).",
    )
    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    run_producer(args)


if __name__ == "__main__":
    main()

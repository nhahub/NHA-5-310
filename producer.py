import json
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

TOPIC = "patient_vitals"
SCHEMA_VERSION = 1
FMT = "%Y-%m-%d %H:%M:%S"
PATIENTS = [f"P{str(i).zfill(3)}" for i in range(1, 11)]  # P001 -> P010

if os.getenv("SEED"):
    random.seed(int(os.environ["SEED"]))

CONDITIONS = ["normal", "warning", "critical"]
WEIGHTS = [70, 20, 10]

RANGES = {
    "normal":   dict(temp=(36.1, 37.5), hr=(60, 95),   sys=(105, 125), dia=(65, 80),  spo2=(96, 100), pain=(0, 3),  nausea=(0, 3)),
    "warning":  dict(temp=(37.8, 38.4), hr=(100, 115), sys=(130, 145), dia=(85, 92),  spo2=(92, 95),  pain=(4, 6),  nausea=(4, 6)),
    "critical": dict(temp=(38.5, 40.0), hr=(120, 150), sys=(150, 180), dia=(95, 110), spo2=(80, 91),  pain=(7, 10), nausea=(7, 10)),
}

# metric -> (unit, {condition: (min, max)})
LABS = {
    "ANC": ("cells/uL", {"normal": (1500, 8000), "warning": (1000, 1499), "critical": (100, 999)}),
    "WBC": ("10^3/uL",  {"normal": (4.0, 11.0),  "warning": (2.0, 3.9),   "critical": (0.5, 1.9)}),
    "HGB": ("g/dL",     {"normal": (12.0, 16.0), "warning": (9.0, 11.9),  "critical": (6.0, 8.9)}),
    "PLT": ("10^3/uL",  {"normal": (150, 400),   "warning": (50, 149),    "critical": (10, 49)}),
}


def ts(dt=None) -> str:
    return (dt or datetime.now(timezone.utc)).strftime(FMT)


def new_event_id() -> str:
    return str(uuid.UUID(int=random.getrandbits(128), version=4))


def base(event_type: str, patient_id: str, source_id: str) -> dict:
    return {
        "event_id": new_event_id(),
        "schema_version": SCHEMA_VERSION,
        "event_type": event_type,
        "patient_id": patient_id,
        "session_id": f"S-{patient_id}-01",
        "source_id": source_id,
        "timestamp": ts(),
    }


def pick_condition() -> str:
    return random.choices(CONDITIONS, weights=WEIGHTS)[0]


def generate_vital(patient_id: str) -> dict:
    r = RANGES[pick_condition()]
    rec = base("vital", patient_id, f"BEDSIDE-{patient_id}")
    rec.update({
        "temperature": round(random.uniform(*r["temp"]), 1),
        "heart_rate": random.randint(*r["hr"]),
        "blood_pressure": f"{random.randint(*r['sys'])}/{random.randint(*r['dia'])}",
        "oxygen_level": random.randint(*r["spo2"]),
    })
    return rec


def generate_nursing(patient_id: str) -> dict:
    r = RANGES[pick_condition()]
    rec = base("nursing", patient_id, "NURSE-STATION-1")
    rec.update({
        "pain_level": random.randint(*r["pain"]),
        "nausea_level": random.randint(*r["nausea"]),
    })
    return rec


def generate_lab(patient_id: str) -> dict:
    metric = random.choice(list(LABS))
    unit, ranges = LABS[metric]
    now = datetime.now(timezone.utc)
    rec = base("lab", patient_id, "LAB-01")
    rec.update({
        "metric": metric,
        "value": round(random.uniform(*ranges[pick_condition()]), 1),
        "unit": unit,
        "result_reported_at": ts(now),
    })
    rec["timestamp"] = rec["result_reported_at"]
    return rec


def make_dirty(record: dict) -> dict:
    """بيبوّظ الداتا عمداً عشان نختبر الـ Validation (FR-02)."""
    t = record["event_type"]
    kinds = ["missing_id", "bad_time", "unknown_patient"]
    if t == "vital":
        kinds += ["missing", "invalid", "bad_format"]
    elif t == "nursing":
        kinds += ["out_of_range"]
    else:
        kinds += ["bad_unit", "negative"]
    kind = random.choice(kinds)

    if kind == "missing_id":
        record["event_id"] = None
    elif kind == "bad_time":
        record["timestamp"] = "not-a-time"
    elif kind == "unknown_patient":
        record["patient_id"] = "P999"
    elif kind == "missing":
        record[random.choice(["temperature", "heart_rate", "oxygen_level"])] = None
    elif kind == "invalid":
        record["heart_rate"] = random.choice([-5, 400])
    elif kind == "bad_format":
        record["blood_pressure"] = "abc"
    elif kind == "out_of_range":
        record["pain_level"] = 99
    elif kind == "bad_unit":
        record["unit"] = "mg/L"
    elif kind == "negative":
        record["value"] = -5.0
    return record


def make_late(record: dict) -> dict:
    """قراءة قديمة بتوصل متأخرة (late event)."""
    late = datetime.now(timezone.utc) - timedelta(seconds=random.randint(90, 180))
    record["timestamp"] = ts(late)
    return record


def main():
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    print(f"Sending to topic '{TOPIC}'... (Ctrl+C to stop)")
    last = None
    tick = 0
    while True:
        tick += 1
        events = [generate_vital(PATIENTS[tick % len(PATIENTS)])]
        if tick % 5 == 0:
            events.append(generate_nursing(random.choice(PATIENTS)))
        if tick % 20 == 0:
            events.append(generate_lab(random.choice(PATIENTS)))

        for record in events:
            roll = random.random()
            if roll < 0.05:
                record = make_dirty(record)           # 5% داتا بايظة
            elif roll < 0.08 and last:
                record = dict(last)                   # 3% duplicate (نفس event_id)
            elif roll < 0.11 and record["event_type"] != "lab":
                record = make_late(record)            # 3% late event

            record["published_at"] = ts()
            producer.send(TOPIC, key=record.get("patient_id") or "unknown", value=record)
            last = record
            print(record)
        time.sleep(1)


if __name__ == "__main__":
    main()
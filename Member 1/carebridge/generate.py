from __future__ import annotations

import csv
import io
import json
import random
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any


BASE_DATE = datetime(2026, 1, 1)
BATCH_ONE_DATE = "2026-06-01"
BATCH_TWO_DATE = "2026-06-02"


def _fmt(value: datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _path(root: Path, source: str, ingest_date: str, batch_id: str) -> Path:
    return (
        root / "data" / "lake" / "landing" / f"source={source}"
        / f"ingest_date={ingest_date}" / f"batch_id={batch_id}" / f"{source}.csv"
    )


def _write_batch(
    root: Path, source: str, ingest_date: str, batch_id: str,
    rows: list[dict[str, Any]],
) -> None:
    path = _path(root, source, ingest_date, batch_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        raise ValueError(f"Cannot write an empty generated batch for {source}")
    buffer = io.StringIO(newline="")
    writer = csv.DictWriter(buffer, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
    _write_immutable(path, buffer.getvalue().encode("utf-8"))


def _write_cdc(root: Path, rows: list[dict[str, Any]]) -> None:
    path = root / "data" / "lake" / "landing" / "cdc" / "cdc_changes.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    content = "".join(json.dumps(row, sort_keys=True) + "\n" for row in rows)
    _write_immutable(path, content.encode("utf-8"))


def _write_immutable(path: Path, contents: bytes) -> None:
    if path.exists():
        if path.read_bytes() != contents:
            raise FileExistsError(
                f"Refusing to overwrite retained landing input: {path}"
            )
        return
    path.write_bytes(contents)


def generate_sources(root: Path, seed: int = 8) -> dict[str, dict[str, int]]:
    """Write the fixed-seed synthetic B001/B002 files in the required landing layout."""
    rng = random.Random(seed)
    cities = ["Chennai", "Salem", "Bengaluru", "Madurai"]
    clinics = [
        {
            "clinic_id": f"C{index:02d}",
            "clinic_name": f"CareBridge Clinic {index}",
            "city": rng.choice(cities),
            "region": "South",
            "active_flag": "Y",
        }
        for index in range(1, 11)
    ]

    patients: list[dict[str, Any]] = []
    for index in range(1, 4001):
        registration = BASE_DATE + timedelta(minutes=rng.randint(0, 30 * 1440))
        patients.append({
            "patient_id": f"P{index:05d}",
            "full_name": f"Synthetic Person {index}",
            "date_of_birth": f"{rng.randint(1950, 2015)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}",
            "city": rng.choice(cities),
            "registration_date": _fmt(registration),
            "source_system": rng.choice(["SQL", "CSV", "PARTNER"]),
            "updated_at": _fmt(registration),
        })

    appointments: list[dict[str, Any]] = []
    visits: list[dict[str, Any]] = []
    for index in range(1, 15501):
        when = BASE_DATE + timedelta(minutes=rng.randint(31 * 1440, 150 * 1440))
        status = rng.choice(["COMPLETED"] * 7 + ["Cancelled", "NO SHOW", "done"])
        appointment = {
            "appointment_id": f"A{index:06d}",
            "patient_id": rng.choice(patients)["patient_id"],
            "clinic_id": rng.choice(clinics)["clinic_id"],
            "appointment_datetime": _fmt(when),
            "appointment_status": status,
            "booking_channel": rng.choice(["APP", "WEB", "PHONE", "WALKIN"]),
            "updated_at": _fmt(when),
        }
        appointments.append(appointment)
        if status in {"COMPLETED", "done"}:
            visits.append({
                "visit_id": f"V{len(visits) + 1:06d}",
                "appointment_id": appointment["appointment_id"],
                "patient_id": appointment["patient_id"],
                "clinic_id": appointment["clinic_id"],
                "visit_datetime": _fmt(when),
                "visit_type": rng.choice(["CONSULT", "LAB", "FOLLOWUP"]),
                "visit_status": "COMPLETED",
            })

    # Keep the challenge's exact deterministic batch volume while making each visit link valid.
    while len(visits) < 12405:
        index = len(visits)
        appointment = appointments[index]
        visits.append({
            "visit_id": f"V{len(visits) + 1:06d}",
            "appointment_id": appointment["appointment_id"],
            "patient_id": appointment["patient_id"],
            "clinic_id": appointment["clinic_id"],
            "visit_datetime": appointment["appointment_datetime"],
            "visit_type": "CONSULT",
            "visit_status": "COMPLETED",
        })
    visits = visits[:12405]

    bills: list[dict[str, Any]] = []
    for visit in visits[:7000]:
        gross = rng.randint(300, 5000)
        discount = rng.choice([0, 0, 50, 100])
        bills.append({
            "bill_id": f"B{len(bills) + 1:06d}",
            "visit_id": visit["visit_id"],
            "bill_date": visit["visit_datetime"],
            "gross_amount": str(gross),
            "discount_amount": str(discount),
            "net_amount": str(gross - discount),
            "bill_status": "ISSUED",
            "updated_at": visit["visit_datetime"],
        })

    payments: list[dict[str, Any]] = []
    for bill in bills:
        if len(payments) == 6275:
            break
        payments.append({
            "payment_id": f"PM{len(payments) + 1:06d}",
            "bill_id": bill["bill_id"],
            "payment_datetime": bill["bill_date"],
            "payment_amount": bill["net_amount"],
            "payment_status": "SUCCESS",
            "payment_reference": f"REF{len(payments) + 1:06d}",
        })

    dirty_appointments = [
        dict(appointments[0], appointment_id="A900001", clinic_id="C99"),
        dict(appointments[1], appointment_id="", clinic_id="C01"),
        dict(appointments[2], appointment_id="A900003", appointment_datetime="not-a-date"),
    ]
    dirty_bill = dict(
        bills[0], bill_id="B900001", gross_amount="-500", net_amount="-500",
    )
    batch_one: dict[str, list[dict[str, Any]]] = {
        "clinics": clinics,
        "patients": patients + patients[:40],
        "appointments": appointments + appointments[:200] + dirty_appointments,
        "visits": visits,
        "billing": bills + [dirty_bill],
        "payments": payments,
    }

    later = "2026-06-02 09:00:00"
    batch_two: dict[str, list[dict[str, Any]]] = {
        "patients": [
            dict(
                patients[0], patient_id=f"P{index:05d}",
                full_name=f"Synthetic Person {index}",
                registration_date=later, updated_at=later,
            )
            for index in range(4001, 4051)
        ],
        "appointments": [
            dict(
                appointments[index], appointment_id=f"A{15501 + index:06d}",
                appointment_datetime=later, updated_at=later,
            )
            for index in range(300)
        ] + appointments[:20],
        "billing": [
            dict(
                bill, discount_amount="200",
                net_amount=str(int(bill["gross_amount"]) - 200),
                bill_status="CORRECTED", updated_at=later,
            )
            for bill in bills[:100]
        ],
    }

    batch_counts: dict[str, dict[str, int]] = {"B001": {}, "B002": {}}
    for source, rows in batch_one.items():
        _write_batch(root, source, BATCH_ONE_DATE, "B001", rows)
        batch_counts["B001"][source] = len(rows)
    for source, rows in batch_two.items():
        _write_batch(root, source, BATCH_TWO_DATE, "B002", rows)
        batch_counts["B002"][source] = len(rows)

    def cdc(operation: str, patient_id: str, sequence: int, day: int, city: str | None) -> dict[str, Any]:
        return {
            "entity": "patient",
            "business_key": patient_id,
            "operation": operation,
            "source_sequence": sequence,
            "event_timestamp": f"2026-06-{day:02d} 10:00:00",
            "payload": {"city": city},
        }

    cdc_rows = []
    for index in range(1, 101):
        patient_id = f"P{index:05d}"
        cdc_rows.append(cdc("UPDATE", patient_id, 2, 3, "Coimbatore"))
        cdc_rows.append(cdc("UPDATE", patient_id, 3, 5, "Trichy"))
    cdc_rows += cdc_rows[:20]
    cdc_rows += [
        cdc("UPDATE", "P00001", 1, 2, "Erode"),
        cdc("DELETE", "P00200", 2, 4, None),
        cdc("INSERT", "P09999", 1, 4, "Salem"),
    ]
    _write_cdc(root, cdc_rows)
    batch_counts["CDC"] = {"cdc_changes": len(cdc_rows)}
    return batch_counts

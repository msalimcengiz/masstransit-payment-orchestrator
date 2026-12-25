"""Guided demo of masstransit-payment-orchestrator. Run with `make demo`; demo/run.sh kills a
worker and RabbitMQ between the phases."""

import base64
import json
import sys
import uuid
from concurrent.futures import ThreadPoolExecutor

from lib import done, http, note, ok, show, step, wait_until

API = "http://gateway:8080"
BANK = "http://bank:8080"
ACME = {"X-Api-Key": "demo-key-acme"}
ADMIN = {"X-Api-Key": "demo-key-admin"}
RABBIT = {"Authorization": "Basic " + base64.b64encode(b"payments:local-demo-only").decode()}
FINAL = ("Completed", "Declined", "Failed")
STATE = "/tmp/payments.json"


def submit(amount: float, card: str = "tok_visa", key: str | None = None, headers: dict | None = None):
    h = dict(ACME if headers is None else headers)
    h["Idempotency-Key"] = key or str(uuid.uuid4())
    return http("POST", f"{API}/payments", {"amount": amount, "currency": "TRY", "cardToken": card}, h)


def submit_many(count: int, amount: float = 10) -> list[str]:
    with ThreadPoolExecutor(16) as pool:
        responses = list(pool.map(lambda i: submit(amount + i), range(count)))
    ok(all(r.status == 202 for r in responses), f"{count} payments submitted, all accepted with 202")
    return [r.json()["id"] for r in responses]


def get(payment_id: str) -> dict:
    return http("GET", f"{API}/payments/{payment_id}", headers=ACME).json()


def finished(payment_id: str, timeout: float = 60) -> dict:
    return wait_until(lambda: get(payment_id), lambda p: p["status"] in FINAL, timeout, every=0.1)


def all_finished(ids: list[str], timeout: float = 120) -> list[dict]:
    def poll():
        with ThreadPoolExecutor(16) as pool:
            return list(pool.map(get, ids))
    return wait_until(poll, lambda ps: all(p["status"] in FINAL for p in ps), timeout, every=0.5)


def ledger() -> dict:
    return http("GET", f"{BANK}/admin/ledger").json()


def faults(**kwargs) -> None:
    http("POST", f"{BANK}/admin/faults", kwargs)


def charged_once(payments: list[dict]) -> bool:
    """Every completed payment has exactly one capture at the bank, for its own amount; the others have none."""
    captures: dict[str, list[float]] = {}
    for c in ledger()["captures"]:
        captures.setdefault(c["reference"], []).append(c["amount"])
    for p in payments:
        got = captures.get(p["id"].replace("-", ""), [])
        if got != ([p["amount"]] if p["status"] == "Completed" else []):
            note(f"payment {p['id']} is {p['status']} but the bank has captures {got}")
            return False
    return True


def queue_depth(name: str) -> int:
    r = http("GET", f"http://rabbitmq:15672/api/queues/%2F/{name}", headers=RABBIT)
    return r.json().get("messages", 0) if r.status == 200 else 0


def basics() -> None:
    step("A payment is accepted at once and processed in the background")
    ok(submit(125.50, headers={}).status == 401, "no merchant key → 401")
    r = submit(125.50)
    show(r)
    ok(r.status == 202 and r.json()["status"] == "Submitted", "POST /payments → 202 Submitted (stored, not charged yet)")
    p = finished(r.json()["id"])
    ok(p["status"] == "Completed", "a moment later GET /payments/{id} → Completed")
    mine = [a for a in ledger()["authorizations"] if a["reference"] == p["id"].replace("-", "")]
    ok(len(mine) == 1 and mine[0]["status"] == "captured" and charged_once([p]),
       "the bank's ledger has one authorization and one capture of 125.50 for it")

    step("Sending the same request again never creates a second payment")
    key = str(uuid.uuid4())
    first, second = submit(60, key=key), submit(60, key=key)
    ok(second.status == 200 and second.headers.get("idempotent-replayed") == "true" and second.json()["id"] == first.json()["id"],
       "same Idempotency-Key again → 200, Idempotent-Replayed: true, same payment id")
    ok(submit(61, key=key).status == 422, "same key with a different amount → 422 idempotency_key_reused")
    key = str(uuid.uuid4())
    with ThreadPoolExecutor(20) as pool:
        copies = list(pool.map(lambda _: submit(45, key=key), range(20)))
    ids = {c.json()["id"] for c in copies}
    ok(sorted(c.status for c in copies) == [200] * 19 + [202] and len(ids) == 1, "20 copies sent at once → one 202, nineteen 200, one payment id")
    ok(charged_once([finished(first.json()["id"]), finished(ids.pop())]), "each of the two payments was captured exactly once")

    step("Declined cards and failed captures end in a clean state")
    declined = finished(submit(80, "tok_declined").json()["id"])
    show(http("GET", f"{API}/payments/{declined['id']}", headers=ACME))
    ok(declined["status"] == "Declined" and declined["failureReason"] == "insufficient_funds", "declined by the bank → Declined, nothing held")
    failed = finished(submit(80, "tok_capture_fails").json()["id"])
    hold = [a for a in ledger()["authorizations"] if a["reference"] == failed["id"].replace("-", "")]
    ok(failed["status"] == "Failed" and hold[0]["status"] == "voided" and charged_once([declined, failed]),
       "authorized but the capture was refused → the saga voids the hold, then Failed; no money taken")

    step("The bank turns unreliable: 20% errors, 15% lost answers, 10% slower than our timeout")
    before = ledger()
    faults(errorRate=0.2, lostResponseRate=0.15, slowRate=0.1, slowMs=2500)
    ids = submit_many(100)
    payments = all_finished(ids, timeout=180)
    faults()
    after = ledger()
    note(f"bank: {after['refused'] - before['refused']} requests refused, {after['lostResponses'] - before['lostResponses']} answers lost, "
         f"{after['slow'] - before['slow']} slow; {after['duplicateRequests'] - before['duplicateRequests']} repeated requests recognised by their key")
    ok(all(p["status"] == "Completed" for p in payments), "all 100 payments Completed")
    ok(charged_once(payments), "the bank's ledger has exactly one capture for each of them")
    ok(after["duplicateRequests"] > before["duplicateRequests"], "retries reached the bank with the same idempotency key, so they were not charged again")

    step("The bank goes down completely")
    faults(down=True)
    seen_before = ledger()["requests"]
    ids = submit_many(30)
    stuck = wait_until(lambda: queue_depth("authorize-payment_error"), lambda n: n >= 30, timeout=60)
    ok(stuck >= 30, f"after the retries, {stuck} commands are parked in the queue authorize-payment_error")
    calls = ledger()["requests"] - seen_before
    note(f"the bank was called {calls} times while it was down; the retries alone would have made 360 calls (30 × 4 deliveries × 3 attempts)")
    ok(calls < 180, "the circuit breaker opened after the first wave of attempts and stopped the rest")
    ok(all(get(i)["status"] == "Authorizing" for i in ids), "all 30 payments wait in Authorizing; nothing is lost, nothing is failed")
    faults()
    payments = all_finished(ids, timeout=120)
    ok(all(p["status"] == "Completed" for p in payments), "bank is back → the Quartz job re-drives them, all 30 Completed")
    ok(all(p["redrives"] > 0 for p in payments) and charged_once(payments), "each was re-driven at least once and captured exactly once")

    step("300 payments are in flight when a worker is SIGKILLed")
    faults(slowRate=1, slowMs=150)  # slow the bank a little so the kill lands in the middle of the work
    json.dump(submit_many(300), open(STATE, "w"))


def after_worker_kill() -> None:
    ids = json.load(open(STATE))
    payments = all_finished(ids, timeout=180)
    faults()
    ok(all(p["status"] == "Completed" for p in payments), "all 300 Completed: the killed worker's unacknowledged messages were redelivered to the other one")
    ok(charged_once(payments), "exactly one capture each")



def broker_down() -> None:
    step("RabbitMQ was just SIGKILLed: the API still accepts payments (transactional outbox)")
    ids = submit_many(20)
    summary = http("GET", f"{API}/admin/summary", headers=ADMIN).json()
    ok(summary["notStarted"] >= 20, f"{summary['notStarted']} payments are stored with their message in the outbox table, waiting for the broker")
    json.dump(ids, open(STATE, "w"))


def after_broker_restart() -> None:
    ids = json.load(open(STATE))
    payments = all_finished(ids, timeout=180)
    ok(all(p["status"] == "Completed" for p in payments) and charged_once(payments), "RabbitMQ is back → the outbox is delivered, all 20 Completed, captured once each")

    step("Audit of everything this demo did, against the bank's ledger")
    summary = wait_until(lambda: http("GET", f"{API}/admin/summary", headers=ADMIN).json(), lambda s: s["unfinished"] + s["notStarted"] == 0, timeout=60)
    show(http("GET", f"{API}/admin/summary", headers=ADMIN))
    bank = ledger()
    completed = summary["byState"].get("Completed", 0)
    per_payment: dict[str, int] = {}
    for c in bank["captures"]:
        per_payment[c["reference"]] = per_payment.get(c["reference"], 0) + 1
    ok(summary["unfinished"] == 0 and summary["notStarted"] == 0, f"{summary['payments']} payments, none unfinished")
    ok(len(bank["captures"]) == completed, f"{completed} Completed payments, {len(bank['captures'])} captures at the bank")
    ok(max(per_payment.values()) == 1, "no payment was captured twice")
    held = [a for a in bank["authorizations"] if a["status"] == "authorized"]
    ok(not held, "no authorization is left on hold")
    metrics = [l for l in http("GET", f"{API}/metrics").body.decode().splitlines() if l.startswith("payments_")]
    for line in metrics[:3]:
        note(line)
    done(f"{summary['payments']} payments, {bank['requests']} bank calls ({bank['duplicateRequests']} repeats absorbed), 0 double charges")


if __name__ == "__main__":
    {"basics": basics, "after_worker_kill": after_worker_kill, "broker_down": broker_down, "after_broker_restart": after_broker_restart}[sys.argv[1]]()

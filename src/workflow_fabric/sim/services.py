"""Simulated external services with a documented idempotency contract.

Every mutating operation takes an `idempotency_key`. The service guarantees:
the first call carrying a key applies the effect exactly once and stores its
result; any later call with the same key returns the stored result and applies
nothing. A call without a key is applied every time (the non-compliant mode,
used by tests as a negative control).

All state lives in one SQLite file so effects can be audited across processes
(for example after a worker process is killed). Faults can be scripted per
operation, including the dangerous "effect applied but the response was lost"
case.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator

from ..errors import FabricError

_SCHEMA = """
CREATE TABLE IF NOT EXISTS calls(id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT, op TEXT, key TEXT, params TEXT, at REAL, outcome TEXT);
CREATE TABLE IF NOT EXISTS effects(id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT, op TEXT, key TEXT, params TEXT, result TEXT, at REAL);
CREATE UNIQUE INDEX IF NOT EXISTS effects_key ON effects(service, op, key) WHERE key IS NOT NULL;
CREATE TABLE IF NOT EXISTS faults(id INTEGER PRIMARY KEY AUTOINCREMENT, service TEXT, op TEXT, action TEXT, consumed INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS stock(sku TEXT PRIMARY KEY, qty INTEGER NOT NULL);
"""


class ServiceError(FabricError):
    """A retryable service failure (timeouts, 5xx)."""

    code = "service_error"
    status = 502


class BusinessError(FabricError):
    """A definitive refusal (declined card, out of stock): retrying cannot help."""

    code = "business_error"
    status = 422
    non_retryable = True


class Effects:
    """Shared, process-safe effect ledger plus fault scripting."""

    def __init__(self, path: str = ":memory:"):
        self.path = path
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
        self._conn.row_factory = sqlite3.Row
        if path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.executescript(_SCHEMA)

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    # -- fault scripting
    def script_faults(self, service: str, op: str, actions: list[str]) -> None:
        """Queue actions consumed one per call: ok | fail_before | fail_after | business | sleep:<seconds>."""
        with self._tx() as c:
            for a in actions:
                c.execute("INSERT INTO faults(service,op,action) VALUES (?,?,?)", (service, op, a))

    def _next_fault(self, c: sqlite3.Connection, service: str, op: str) -> str:
        row = c.execute("SELECT id,action FROM faults WHERE service=? AND op=? AND consumed=0 ORDER BY id LIMIT 1", (service, op)).fetchone()
        if row is None:
            return "ok"
        c.execute("UPDATE faults SET consumed=1 WHERE id=?", (row["id"],))
        return row["action"]

    # -- the contract
    def invoke(self, service: str, op: str, key: str | None, params: dict[str, Any],
               apply: Callable[[sqlite3.Connection], Any]) -> Any:
        """Apply `apply` at most once per idempotency key; return the stored result on repeats."""
        with self._tx() as c:  # the call log and fault consumption must survive a refusal below
            fault = self._next_fault(c, service, op)
            c.execute("INSERT INTO calls(service,op,key,params,at,outcome) VALUES (?,?,?,?,?,?)",
                      (service, op, key, json.dumps(params, sort_keys=True), time.time(), fault))
        if fault == "fail_before":
            raise ServiceError(f"{service}.{op} unavailable (injected, no effect applied)")
        with self._tx() as c:
            prior = None if key is None else c.execute(
                "SELECT result FROM effects WHERE service=? AND op=? AND key=?", (service, op, key)).fetchone()
            if prior is not None:
                result = json.loads(prior["result"])
            elif fault == "business":
                raise BusinessError(f"{service}.{op} refused by the service")
            else:
                result = apply(c)
                c.execute("INSERT INTO effects(service,op,key,params,result,at) VALUES (?,?,?,?,?,?)",
                          (service, op, key, json.dumps(params, sort_keys=True), json.dumps(result, sort_keys=True), time.time()))
        if fault == "fail_after":
            raise ServiceError(f"{service}.{op} timed out (injected, effect WAS applied)")
        if fault.startswith("sleep:"):
            time.sleep(float(fault.split(":", 1)[1]))
        return result

    # -- audit
    def effects(self, service: str | None = None, op: str | None = None) -> list[dict[str, Any]]:
        q, p = "SELECT * FROM effects WHERE 1=1", []
        if service:
            q += " AND service=?"
            p.append(service)
        if op:
            q += " AND op=?"
            p.append(op)
        with self._lock:
            return [dict(r) | {"result": json.loads(r["result"]), "params": json.loads(r["params"])} for r in self._conn.execute(q + " ORDER BY id", p)]

    def call_count(self, service: str, op: str) -> int:
        with self._lock:
            return self._conn.execute("SELECT COUNT(*) FROM calls WHERE service=? AND op=?", (service, op)).fetchone()[0]

    def set_stock(self, sku: str, qty: int) -> None:
        with self._tx() as c:
            c.execute("INSERT INTO stock(sku,qty) VALUES (?,?) ON CONFLICT(sku) DO UPDATE SET qty=excluded.qty", (sku, qty))

    def stock(self, sku: str) -> int:
        with self._lock:
            r = self._conn.execute("SELECT qty FROM stock WHERE sku=?", (sku,)).fetchone()
            return r["qty"] if r else 0

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def _id(prefix: str, *parts: Any) -> str:
    """Deterministic opaque identifier derived from the request (stable across processes)."""
    return prefix + hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:12]


class Payments:
    def __init__(self, fx: Effects):
        self.fx = fx

    def charge(self, key: str | None, order_id: str, amount_cents: int, card_token: str = "tok_ok") -> dict[str, Any]:
        if card_token == "tok_declined":
            raise BusinessError("card declined")
        return self.fx.invoke("payments", "charge", key, {"order": order_id, "amount": amount_cents},
                              lambda c: {"charge_id": _id("ch_", key or time.time_ns(), order_id), "amount_cents": amount_cents})

    def refund(self, key: str | None, charge_id: str, amount_cents: int) -> dict[str, Any]:
        return self.fx.invoke("payments", "refund", key, {"charge": charge_id, "amount": amount_cents},
                              lambda c: {"refund_id": _id("re_", key or time.time_ns(), charge_id), "amount_cents": amount_cents})

    def net_cents(self, order_id: str) -> int:
        net = 0
        for e in self.fx.effects("payments"):
            if e["params"].get("order") == order_id and e["op"] == "charge":
                net += e["params"]["amount"]
        charges = {e["result"]["charge_id"]: e["params"]["order"] for e in self.fx.effects("payments", "charge")}
        for e in self.fx.effects("payments", "refund"):
            if charges.get(e["params"]["charge"]) == order_id:
                net -= e["params"]["amount"]
        return net


class Inventory:
    def __init__(self, fx: Effects):
        self.fx = fx

    def reserve(self, key: str | None, sku: str, qty: int) -> dict[str, Any]:
        def apply(c: sqlite3.Connection) -> dict[str, Any]:
            row = c.execute("SELECT qty FROM stock WHERE sku=?", (sku,)).fetchone()
            if row is None or row["qty"] < qty:
                raise BusinessError(f"insufficient stock for {sku}")
            c.execute("UPDATE stock SET qty=qty-? WHERE sku=?", (qty, sku))
            return {"reservation_id": _id("rv_", key or time.time_ns(), sku), "sku": sku, "qty": qty}
        return self.fx.invoke("inventory", "reserve", key, {"sku": sku, "qty": qty}, apply)

    def release(self, key: str | None, sku: str, qty: int) -> dict[str, Any]:
        def apply(c: sqlite3.Connection) -> dict[str, Any]:
            c.execute("INSERT INTO stock(sku,qty) VALUES (?,?) ON CONFLICT(sku) DO UPDATE SET qty=qty+excluded.qty", (sku, qty))
            return {"released": qty}
        return self.fx.invoke("inventory", "release", key, {"sku": sku, "qty": qty}, apply)


class Shipping:
    def __init__(self, fx: Effects):
        self.fx = fx

    def create(self, key: str | None, order_id: str, address: str) -> dict[str, Any]:
        if "FAIL" in address:
            raise BusinessError("address not serviceable")
        return self.fx.invoke("shipping", "create", key, {"order": order_id, "address": address},
                              lambda c: {"shipment_id": _id("sh_", key or time.time_ns(), order_id), "carrier": "synthetic-post"})

    def cancel(self, key: str | None, shipment_id: str) -> dict[str, Any]:
        return self.fx.invoke("shipping", "cancel", key, {"shipment": shipment_id}, lambda c: {"cancelled": shipment_id})


class Notifications:
    def __init__(self, fx: Effects):
        self.fx = fx

    def send(self, key: str | None, to: str, template: str, data: dict[str, Any] | None = None) -> dict[str, Any]:
        return self.fx.invoke("notifications", "send", key, {"to": to, "template": template, "data": data or {}},
                              lambda c: {"message_id": _id("msg_", key or time.time_ns(), to, template)})


class Lending:
    """Credit bureau, identity checks and loan disbursement for the loan-approval workflow."""

    def __init__(self, fx: Effects):
        self.fx = fx

    @staticmethod
    def score_for(applicant_id: str) -> int:
        return 300 + int(hashlib.sha256(applicant_id.encode()).hexdigest(), 16) % 551  # deterministic 300..850

    def credit_score(self, applicant_id: str) -> dict[str, Any]:
        return {"applicant_id": applicant_id, "score": self.score_for(applicant_id)}

    def verify_identity(self, applicant_id: str) -> dict[str, Any]:
        return {"applicant_id": applicant_id, "verified": not applicant_id.startswith("synthetic-fraud")}

    def disburse(self, key: str | None, loan_id: str, amount_cents: int) -> dict[str, Any]:
        return self.fx.invoke("lending", "disburse", key, {"loan": loan_id, "amount": amount_cents},
                              lambda c: {"transfer_id": _id("tr_", key or time.time_ns(), loan_id), "amount_cents": amount_cents})

    def reverse(self, key: str | None, transfer_id: str) -> dict[str, Any]:
        return self.fx.invoke("lending", "reverse", key, {"transfer": transfer_id}, lambda c: {"reversed": transfer_id})


class Warehouse:
    """Synthetic data warehouse for the pipeline workflow: deterministic partitions and a keyed loader."""

    @staticmethod
    def rows(partition: str, n: int = 50) -> list[dict[str, Any]]:
        seed = int(hashlib.sha256(partition.encode()).hexdigest()[:8], 16)
        return [{"id": f"{partition}-{i}", "value": (seed + i * 7919) % 1000} for i in range(n)]

    def __init__(self, fx: Effects):
        self.fx = fx

    def load(self, key: str | None, table: str, partition: str, total: int, count: int) -> dict[str, Any]:
        return self.fx.invoke("warehouse", "load", key, {"table": table, "partition": partition, "total": total, "count": count},
                              lambda c: {"loaded": count, "partition": partition})

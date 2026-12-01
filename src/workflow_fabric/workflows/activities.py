"""Activity implementations for the business workflows, backed by the simulated services."""

from __future__ import annotations

from typing import Any

from ..sim.services import Effects, Inventory, Lending, Notifications, Payments, Shipping, Warehouse
from ..worker.sdk import ActivityContext, Worker


def register_business_activities(worker: Worker, fx: Effects) -> None:
    """Register every demo activity. All effects pass the task's idempotency key to the service."""
    pay, inv, ship, mail, lend, wh = Payments(fx), Inventory(fx), Shipping(fx), Notifications(fx), Lending(fx), Warehouse(fx)

    @worker.activity("inventory.reserve")
    def reserve(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return inv.reserve(ctx.idempotency_key, i["sku"], i["qty"])

    @worker.activity("inventory.release")
    def release(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return inv.release(ctx.idempotency_key, i["sku"], i["qty"])

    @worker.activity("payments.charge")
    def charge(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return pay.charge(ctx.idempotency_key, i["order_id"], i["amount_cents"], i.get("card_token", "tok_ok"))

    @worker.activity("payments.refund")
    def refund(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return pay.refund(ctx.idempotency_key, i["charge_id"], i["amount_cents"])

    @worker.activity("shipping.create")
    def ship_create(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return ship.create(ctx.idempotency_key, i["order_id"], i["address"])

    @worker.activity("shipping.cancel")
    def ship_cancel(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return ship.cancel(ctx.idempotency_key, i["shipment_id"])

    @worker.activity("notify.send")
    def notify(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return mail.send(ctx.idempotency_key, i["to"], i["template"], i.get("data"))

    @worker.activity("lending.credit_score")
    def credit(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return lend.credit_score(i["applicant_id"])

    @worker.activity("lending.verify_identity")
    def identity(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return lend.verify_identity(i["applicant_id"])

    @worker.activity("lending.disburse")
    def disburse(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return lend.disburse(ctx.idempotency_key, i["loan_id"], i["amount_cents"])

    @worker.activity("lending.reverse")
    def reverse(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return lend.reverse(ctx.idempotency_key, i["transfer_id"])

    @worker.activity("pipeline.plan")
    def plan(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return [f"{i['dataset']}/p{n:03d}" for n in range(i["partitions"])]

    @worker.activity("pipeline.transform")
    def transform(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        rows = wh.rows(i["partition"])
        return {"partition": i["partition"], "rows": len(rows), "total": sum(r["value"] for r in rows)}

    @worker.activity("pipeline.check")
    def check(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        parts = i["partitions"]
        bad = [p["partition"] for p in parts if p["rows"] <= 0]
        return {"checked": len(parts), "failed": bad, "ok": not bad}

    @worker.activity("pipeline.load")
    def load(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return wh.load(ctx.idempotency_key, i["dataset"], i["partition"], i["total"], i["rows"])

    @worker.activity("pipeline.unload")
    def unload(ctx: ActivityContext, i: dict[str, Any]) -> Any:
        return fx.invoke("warehouse", "unload", ctx.idempotency_key, {"partition": i["partition"]}, lambda c: {"unloaded": i["partition"]})

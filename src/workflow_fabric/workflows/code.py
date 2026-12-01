"""A hand-written (code) workflow: subscription dunning with signals, timers and cancellation."""

from __future__ import annotations

from typing import Any, Generator

from ..core.runner import ActivityFailure, WorkflowContext, WorkflowFailure

DUNNING_GRACE_SECONDS = 3 * 86_400
MAX_CHARGE_ATTEMPTS = 3


def subscription_dunning(ctx: WorkflowContext, input: dict[str, Any]) -> Generator[Any, Any, Any]:
    """Charge an invoice; on failure, notify and wait for a new payment method (signal) or a grace timeout."""
    invoice = input["invoice_id"]
    for attempt in range(1, MAX_CHARGE_ATTEMPTS + 1):
        try:
            charge = yield ctx.activity("payments.charge", {"order_id": invoice, "amount_cents": input["amount_cents"],
                                                            "card_token": input.get("card_token", "tok_ok")},
                                        key=f"charge-{attempt}", retry={"max_attempts": 2, "initial_interval": 0.5})
            return {"status": "paid", "attempt": attempt, "charge_id": charge["charge_id"]}
        except ActivityFailure as failure:
            yield ctx.activity("notify.send", {"to": input["customer"], "template": "payment_failed",
                                               "data": {"invoice": invoice, "attempt": attempt, "reason": failure.type}},
                               key=f"notify-{attempt}")
            if attempt == MAX_CHARGE_ATTEMPTS:
                break
            update, grace = ctx.wait_signal("payment_method_updated"), ctx.sleep(DUNNING_GRACE_SECONDS)
            which, payload = yield ctx.any([update, grace])
            if which == 0:
                grace.cancel()
                input = {**input, "card_token": payload.get("card_token", "tok_ok")}
            else:
                update.cancel()
    raise WorkflowFailure(f"invoice {invoice} could not be collected", "CollectionFailed", {"attempts": MAX_CHARGE_ATTEMPTS})

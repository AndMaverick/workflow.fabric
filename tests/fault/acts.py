"""Activities for the process fault tests (loaded into worker processes with `--register`)."""
from __future__ import annotations

import os
import time
from typing import Any

from workflow_fabric.sim.services import Effects, Payments
from workflow_fabric.workflows.activities import register_business_activities


def register(worker: Any) -> None:
    fx = Effects(os.environ["FAULT_LEDGER"])
    register_business_activities(worker, fx)
    pay = Payments(fx)

    def charge_then_hold(key_of: Any):
        def run(ctx: Any, i: dict[str, Any]) -> Any:
            out = pay.charge(key_of(ctx), i["order_id"], i["amount_cents"])
            marker = i["marker"]
            first = not os.path.exists(marker)
            with open(marker, "a") as f:  # tells the test the effect has been applied
                f.write(f"{ctx.attempt}\n")
            if first:
                time.sleep(i.get("hold", 60))  # the test kills this process here: effect applied, result never reported
            return out
        return run

    worker.register("slow.charge", charge_then_hold(lambda ctx: ctx.idempotency_key))
    worker.register("slow.charge_without_key", charge_then_hold(lambda ctx: None))  # violates the contract on purpose

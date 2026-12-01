import pytest

from tests.e2e.conftest import Env, find_applicant
from workflow_fabric.sim.services import Lending

ORDER = {"order_id": "ord-1", "customer_email": "pat@example.test", "address": "1 Synthetic Way", "card_token": "tok_ok",
         "items": [{"sku": "SKU-A", "qty": 2, "unit_cents": 1500}, {"sku": "SKU-B", "qty": 1, "unit_cents": 4000}]}


def stocked(env, a=10, b=10):
    env.fx.set_stock("SKU-A", a)
    env.fx.set_stock("SKU-B", b)


# ---- order fulfilment (saga) ----------------------------------------------------------

def test_order_happy_path_has_exactly_one_effect_per_step(env):
    stocked(env)
    d = env.wait(env.start("order-fulfilment", ORDER))
    assert d["status"] == "completed", d
    assert d["result"]["total_cents"] == 7000 and d["result"]["notified"] is True
    ops = env.effect_ops()
    assert ops.count(("payments", "charge")) == 1 and ops.count(("shipping", "create")) == 1
    assert ops.count(("inventory", "reserve")) == 2 and ops.count(("notifications", "send")) == 1
    assert (env.fx.stock("SKU-A"), env.fx.stock("SKU-B")) == (8, 9)
    assert env.pay.net_cents("ord-1") == 7000
    assert env.engine.check_integrity() == []


def test_out_of_stock_on_second_item_releases_the_first_and_never_charges(env):
    stocked(env, a=10, b=0)
    d = env.wait(env.start("order-fulfilment", ORDER))
    assert d["status"] == "failed" and d["error"]["type"] == "business_error"
    comp = d["error"]["details"]["compensation"]
    assert [c["status"] for c in comp] == ["compensated"]
    assert env.fx.stock("SKU-A") == 10  # reservation was returned
    assert ("payments", "charge") not in env.effect_ops()


def test_shipping_failure_refunds_then_releases_in_reverse_order(env):
    stocked(env)
    d = env.wait(env.start("order-fulfilment", {**ORDER, "address": "FAIL street"}))
    assert d["status"] == "failed"
    ops = env.effect_ops()
    assert ops.index(("payments", "charge")) < ops.index(("payments", "refund")) < ops.index(("inventory", "release"))
    assert env.pay.net_cents("ord-1") == 0
    assert (env.fx.stock("SKU-A"), env.fx.stock("SKU-B")) == (10, 10)
    assert [c["status"] for c in d["error"]["details"]["compensation"]] == ["compensated"] * 3


def test_declined_card_compensates_reservations(env):
    stocked(env)
    d = env.wait(env.start("order-fulfilment", {**ORDER, "card_token": "tok_declined"}))
    assert d["status"] == "failed" and (env.fx.stock("SKU-A"), env.fx.stock("SKU-B")) == (10, 10)


def test_notification_failure_does_not_fail_the_order(env):
    stocked(env)
    env.fx.script_faults("notifications", "send", ["business"])
    d = env.wait(env.start("order-fulfilment", ORDER))
    assert d["status"] == "completed" and d["result"]["notified"] is False


@pytest.mark.parametrize("faults", [["fail_before", "fail_before", "ok"], ["fail_after", "ok"], ["fail_after", "fail_after", "fail_after", "ok"]])
def test_retried_charge_never_duplicates_the_effect(env, faults):
    """The dangerous case: the service applied the charge but the response was lost."""
    stocked(env)
    env.fx.script_faults("payments", "charge", faults)
    d = env.wait(env.start("order-fulfilment", ORDER), timeout=20)
    assert d["status"] == "completed"
    assert env.fx.call_count("payments", "charge") == len(faults)  # the service really was called repeatedly
    assert len(env.fx.effects("payments", "charge")) == 1          # but the money moved once
    assert env.pay.net_cents("ord-1") == 7000


def test_fraud_review_approve_reject_and_timeout():
    big = {**ORDER, "order_id": "ord-big", "items": [{"sku": "SKU-A", "qty": 1, "unit_cents": 900_000}]}
    with Env() as env:
        stocked(env)
        eid = env.start("order-fulfilment", big)
        env.wait_for(lambda: env.engine.list_approvals("acme"), what="approval request")
        assert ("payments", "charge") not in env.effect_ops()  # nothing is charged before approval
        env.engine.decide_approval("acme", eid, "fraud_review", "approved", "kim", "ok", {"approver:risk"})
        d = env.wait(eid)
        assert d["status"] == "completed" and env.pay.net_cents("ord-big") == 900_000
    with Env() as env:
        stocked(env)
        eid = env.start("order-fulfilment", big)
        env.wait_for(lambda: env.engine.list_approvals("acme"))
        env.engine.decide_approval("acme", eid, "fraud_review", "rejected", "kim", "suspicious", {"approver:risk"})
        d = env.wait(eid)
        assert d["status"] == "failed" and d["error"]["type"] == "ApprovalRejected"
        assert env.fx.stock("SKU-A") == 10  # reservation released
    with Env() as env:
        stocked(env)
        eid = env.start("order-fulfilment", big)
        env.wait_for(lambda: env.engine.list_approvals("acme"))
        env.engine.clock.advance(86_401)
        d = env.wait(eid)
        assert d["status"] == "failed" and env.fx.stock("SKU-A") == 10 and ("payments", "charge") not in env.effect_ops()


def test_cancelling_a_waiting_order_releases_its_reservation():
    big = {**ORDER, "order_id": "ord-c", "items": [{"sku": "SKU-A", "qty": 3, "unit_cents": 900_000}]}
    with Env() as env:
        stocked(env)
        eid = env.start("order-fulfilment", big)
        env.wait_for(lambda: env.engine.list_approvals("acme"))
        assert env.fx.stock("SKU-A") == 7
        env.engine.cancel("acme", eid, "customer changed mind")
        d = env.wait(eid)
        assert d["status"] == "cancelled" and env.fx.stock("SKU-A") == 10


# ---- loan approval (timers, manual approval) -------------------------------------------------

def test_loan_auto_approved_after_cooling_off_timer():
    good = find_applicant(lambda s: s >= 720)
    with Env() as env:
        eid = env.start("loan-approval", {"applicant_id": good, "amount_cents": 1_000_000})
        env.wait_for(lambda: env.engine.describe("acme", eid)["open_timers"], what="cooling-off timer")
        assert env.fx.effects("lending", "disburse") == []  # money does not move during the cooling-off period
        env.engine.clock.advance(259_199)
        env.wait_for(lambda: True)
        assert env.engine.describe("acme", eid)["status"] == "running"
        env.engine.clock.advance(2)
        d = env.wait(eid)
        assert d["status"] == "completed" and d["result"]["decision"] == "approved" and d["result"]["route"] == "approve"
        assert len(env.fx.effects("lending", "disburse")) == 1


def test_loan_rejected_for_low_score_and_for_failed_identity():
    low = find_applicant(lambda s: s < 500)
    with Env() as env:
        d = env.wait(env.start("loan-approval", {"applicant_id": low, "amount_cents": 100}))
        assert d["result"]["decision"] == "rejected" and d["result"]["transfer_id"] is None
        d = env.wait(env.start("loan-approval", {"applicant_id": "synthetic-fraud-1", "amount_cents": 100}))
        assert d["result"]["decision"] == "rejected"
        assert env.fx.effects("lending", "disburse") == []


def test_loan_manual_review_approved_then_reversible_disbursement():
    mid = find_applicant(lambda s: 500 <= s < 720)
    with Env() as env:
        eid = env.start("loan-approval", {"applicant_id": mid, "amount_cents": 500_000})
        env.wait_for(lambda: env.engine.list_approvals("acme"))
        env.engine.decide_approval("acme", eid, "underwriting", "approved", "uma", None, {"approver:underwriter"})
        env.wait_for(lambda: env.engine.describe("acme", eid)["open_timers"])
        env.engine.clock.advance(259_201)
        d = env.wait(eid)
        assert d["result"]["decision"] == "approved" and d["result"]["route"] == "review"


def test_loan_review_times_out_after_48_hours_as_rejection():
    mid = find_applicant(lambda s: 500 <= s < 720)
    with Env() as env:
        eid = env.start("loan-approval", {"applicant_id": mid, "amount_cents": 500_000})
        env.wait_for(lambda: env.engine.list_approvals("acme"))
        env.engine.clock.advance(172_801)
        d = env.wait(eid)
        assert d["result"]["decision"] == "rejected" and env.fx.effects("lending", "disburse") == []


def test_wrong_role_cannot_approve_a_loan():
    mid = find_applicant(lambda s: 500 <= s < 720)
    from workflow_fabric.errors import Forbidden
    with Env() as env:
        eid = env.start("loan-approval", {"applicant_id": mid, "amount_cents": 500_000})
        env.wait_for(lambda: env.engine.list_approvals("acme"))
        with pytest.raises(Forbidden):
            env.engine.decide_approval("acme", eid, "underwriting", "approved", "eve", None, {"approver:risk"})


# ---- data pipeline: fan-out / fan-in / child workflow ------------------------------------------------

def test_pipeline_fans_out_aggregates_and_loads_every_partition_once():
    with Env(slots=8) as env:
        d = env.wait(env.start("data-pipeline", {"dataset": "sales", "partitions": 12}), timeout=30)
        assert d["status"] == "completed", d
        expected = [Lending and __import__("workflow_fabric.sim.services", fromlist=["Warehouse"]).Warehouse.rows(f"sales/p{n:03d}") for n in range(12)]
        assert d["result"]["rows"] == sum(len(r) for r in expected)
        assert d["result"]["total"] == sum(x["value"] for r in expected for x in r)
        assert d["result"]["quality"] == {"checked": 12, "failed": [], "ok": True} and d["result"]["loaded"] == 12
        assert len(env.fx.effects("warehouse", "load")) == 12
        assert len(d["children"]) == 1
        assert env.engine.check_integrity() == []


def test_pipeline_bounds_fanout_concurrency():
    import threading
    import time
    with Env(slots=16) as env:
        live, peak, lock = [0], [0], threading.Lock()
        orig = env.workers[0].handlers["pipeline.transform"]

        def slow(ctx, i):
            with lock:
                live[0] += 1
                peak[0] = max(peak[0], live[0])
            time.sleep(0.05)
            try:
                return orig(ctx, i)
            finally:
                with lock:
                    live[0] -= 1
        env.workers[0].handlers["pipeline.transform"] = slow
        d = env.wait(env.start("data-pipeline", {"dataset": "x", "partitions": 20}), timeout=30)
        assert d["status"] == "completed" and 2 <= peak[0] <= 4  # definition says max_concurrency 4


def test_pipeline_load_failure_unloads_completed_partitions_in_reverse():
    with Env(slots=1) as env:  # one slot makes completion order deterministic
        env.fx.script_faults("warehouse", "load", ["ok", "ok", "business"])
        d = env.wait(env.start("data-pipeline", {"dataset": "z", "partitions": 5}), timeout=30)
        assert d["status"] == "failed"
        unloads = [e["params"]["partition"] for e in env.fx.effects("warehouse", "unload")]
        loads = [e["params"]["partition"] for e in env.fx.effects("warehouse", "load")]
        assert len(loads) == 2 and unloads == loads[::-1]


# ---- code workflow: dunning -----------------------------------------------------------------------------

def test_dunning_recovers_after_customer_updates_payment_method():
    with Env() as env:
        eid = env.start("subscription-dunning", {"invoice_id": "inv-1", "amount_cents": 999, "customer": "c@x.test", "card_token": "tok_declined"})
        env.wait_for(lambda: env.engine.describe("acme", eid)["open_timers"], what="grace timer")
        assert len(env.fx.effects("notifications", "send")) == 1
        env.engine.signal("acme", eid, "payment_method_updated", {"card_token": "tok_ok"})
        d = env.wait(eid)
        assert d["result"]["status"] == "paid" and d["result"]["attempt"] == 2
        assert env.pay.net_cents("inv-1") == 999


def test_dunning_gives_up_after_three_failed_collection_cycles():
    with Env() as env:
        eid = env.start("subscription-dunning", {"invoice_id": "inv-2", "amount_cents": 5, "customer": "c@x.test", "card_token": "tok_declined"})
        for _ in range(2):
            env.wait_for(lambda: env.engine.describe("acme", eid)["open_timers"], what="grace timer")
            env.engine.clock.advance(3 * 86_400 + 1)
            env.wait_for(lambda: not env.engine.describe("acme", eid)["open_timers"] or env.engine.describe("acme", eid)["status"] != "running")
        d = env.wait(eid)
        assert d["status"] == "failed" and d["error"]["type"] == "CollectionFailed"
        assert len(env.fx.effects("notifications", "send")) == 3 and env.fx.effects("payments", "charge") == []

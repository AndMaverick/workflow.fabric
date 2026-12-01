"""The full lifecycle through real processes: HTTP server, client, worker processes, with failure, crash,
recovery, a human decision and successful completion; and the failing path with saga compensation.

Each test ends with the offline check (integrity of the derived tables and deterministic replay of every history).
"""
import pytest

from tests.fault.procs import Cluster
from workflow_fabric.client import FabricClient

pytestmark = [pytest.mark.process, pytest.mark.slow]

ORDER = {"order_id": "ord-1", "customer_email": "pat@example.test", "address": "1 Synthetic Way", "card_token": "tok_ok",
         "items": [{"sku": "SKU-A", "qty": 2, "unit_cents": 1500}, {"sku": "SKU-B", "qty": 1, "unit_cents": 4000}]}


@pytest.fixture
def cluster(tmp_path):
    cl = Cluster(str(tmp_path))
    yield cl
    cl.stop_all()


def ops(cl):
    return [(e["service"], e["op"]) for e in cl.fx.effects()]


def test_order_survives_service_failures_a_server_crash_a_worker_crash_and_waits_for_a_human(cluster):
    cl = cluster
    cl.start_server()
    c = cl.client()
    cl.fx.set_stock("SKU-A", 10)
    cl.fx.set_stock("SKU-B", 10)
    cl.fx.script_faults("payments", "charge", ["fail_after", "ok"])   # the charge is applied, the reply is lost, the retry must not charge again
    cl.fx.script_faults("shipping", "create", ["fail_before", "ok"])  # an ordinary transient failure
    cl.start_worker("w1")
    big = {**ORDER, "items": [{"sku": "SKU-A", "qty": 1, "unit_cents": 600_000}]}  # above the fraud review threshold
    c.start_execution("order-fulfilment", big, execution_id="ord-1")
    cl.wait_for(lambda: c.list_approvals(), 30, "the fraud review to be requested")
    assert ("payments", "charge") not in ops(cl)  # nothing is charged before the human decides

    cl.workers["w1"].kill()   # the worker dies while the order waits on a person
    cl.restart_server()       # and so does the server (SIGKILL, same port, same database file)
    cl.start_worker("w2")
    assert [a["step"] for a in c.list_approvals()] == ["fraud_review"], "the pending approval must survive a crash"
    assert c.describe("ord-1")["status"] == "running"

    approver_token = cl.admin().create_token(["approver:risk"], "risk-officer", tenant=cl.tenant, platform=True)["token"]
    approver = FabricClient(cl.url, approver_token, retries=0)
    approver.decide_approval("ord-1", "fraud_review", "approved", comment="synthetic review passed")

    d = cl.wait_closed(["ord-1"], timeout=60)["ord-1"]
    assert d["status"] == "completed", d
    assert d["result"]["total_cents"] == 600_000 and d["result"]["notified"] is True
    assert cl.fx.call_count("payments", "charge") == 2 and len(cl.fx.effects("payments", "charge")) == 1  # retried, applied once
    assert cl.fx.call_count("shipping", "create") == 2 and len(cl.fx.effects("shipping", "create")) == 1
    assert cl.fx.stock("SKU-A") == 9
    types = [e["type"] for e in c.history("ord-1")]
    assert types.count("ActivityAttemptFailed") >= 2 and "ExecutionCompleted" in types[-2:]
    assert cl.verify_offline()["executions_replayed"] == 1


def test_a_declined_card_after_a_server_crash_compensates_in_reverse_order(cluster):
    cl = cluster
    cl.start_server()
    c = cl.client()
    cl.fx.set_stock("SKU-A", 10)
    cl.fx.set_stock("SKU-B", 10)
    cl.fx.script_faults("inventory", "reserve", ["sleep:0.4", "sleep:0.4"])  # keeps the workflow in flight long enough to crash it
    cl.start_worker("w1")
    c.start_execution("order-fulfilment", {**ORDER, "card_token": "tok_declined"}, execution_id="ord-2")
    cl.wait_for(lambda: len(cl.fx.effects("inventory", "reserve")) >= 1, 30, "the first reservation")
    cl.restart_server()

    d = cl.wait_closed(["ord-2"], timeout=60)["ord-2"]
    assert d["status"] == "failed", d
    assert [x["status"] for x in d["error"]["details"]["compensation"]] == ["compensated"] * 2
    assert (cl.fx.stock("SKU-A"), cl.fx.stock("SKU-B")) == (10, 10)  # both reservations were returned
    assert ("payments", "charge") not in ops(cl)
    reserved = [e["key"] for e in cl.fx.effects("inventory", "reserve")]
    assert len(reserved) == len(set(reserved)) == 2
    assert cl.verify_offline()["executions_replayed"] == 1

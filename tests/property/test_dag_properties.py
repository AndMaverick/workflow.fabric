"""Property-based tests: DAG validity, scheduling order, saga ordering, replay prefixes."""
import random

from hypothesis import given, strategies as st

from workflow_fabric.core import events as ev
from workflow_fabric.core.dag import make_workflow
from workflow_fabric.core.definition import Definition
from workflow_fabric.core.projection import project
from workflow_fabric.core.runner import replay
from workflow_fabric.errors import DefinitionError
from workflow_fabric.testing import Simulator


@st.composite
def dags(draw, max_steps=9, with_comp=True):
    n = draw(st.integers(1, max_steps))
    steps = []
    for i in range(n):
        earlier = list(range(i))
        deps = draw(st.lists(st.sampled_from(earlier), unique=True, max_size=3)) if earlier else []
        kind = draw(st.sampled_from(["activity", "activity", "activity", "timer", "compute"]))
        s = {"id": f"s{i}", "type": kind, "after": [f"s{d}" for d in deps]}
        if kind == "activity":
            s["activity"] = f"act{i}"
            if with_comp and draw(st.booleans()):
                s["compensate"] = f"undo{i}"
        elif kind == "timer":
            s["duration"] = draw(st.integers(1, 5))
        else:
            s["value"] = i
        steps.append(s)
    # shuffle definition order: validation must not depend on declaration order
    order = draw(st.permutations(range(n)))
    return {"name": "gen", "version": 1, "steps": [steps[i] for i in order]}


@given(dags())
def test_topological_order_and_levels_respect_dependencies(raw):
    d = Definition.from_dict(raw)
    pos = {sid: i for i, sid in enumerate(d.topo)}
    assert sorted(pos) == sorted(s["id"] for s in raw["steps"])
    for sid, deps in d.deps.items():
        assert all(pos[x] < pos[sid] for x in deps)
    level = {sid: i for i, wave in enumerate(d.levels()) for sid in wave}
    for sid, deps in d.deps.items():
        assert all(level[x] < level[sid] for x in deps)
        assert (level[sid] == 0) == (not deps)


@given(dags(max_steps=8), st.data())
def test_any_back_edge_creates_a_reported_cycle(raw, data):
    d = Definition.from_dict(raw)
    # pick a step with a transitive dependency chain a -> ... -> b, then make a depend on b's descendant
    order = list(d.topo)
    i = data.draw(st.integers(0, len(order) - 1))
    j = data.draw(st.integers(i, len(order) - 1))
    first, last = order[i], order[j]
    # make `first` depend on `last`, and ensure `last` reaches `first` through an explicit chain
    by_id = {s["id"]: s for s in raw["steps"]}
    chain = order[i:j + 1]
    for a, b in zip(chain, chain[1:]):
        by_id[b].setdefault("after", [])
        if a not in by_id[b]["after"]:
            by_id[b]["after"].append(a)
    by_id[first]["after"] = list(by_id[first].get("after", [])) + [last]
    try:
        Definition.from_dict(raw)
        raise AssertionError("cycle not detected")
    except DefinitionError as e:
        if first == last:
            assert any("depends on itself" in p for p in e.problems)
            return
        cyc = next(p for p in e.problems if "cycle" in p).split(": ", 1)[1].split(" -> ")
        assert cyc[0] == cyc[-1]
        deps_of = {s["id"]: set(s.get("after", [])) for s in raw["steps"]}
        # in execution order each element must be a dependency of the next
        for a, b in zip(cyc, cyc[1:]):
            assert a in deps_of[b]


def drive(sim: Simulator, rng: random.Random, fail_prob: float = 0.0, max_actions: int = 200):
    """Randomly complete/fail activities and advance time until quiescent."""
    for _ in range(max_actions):
        if sim.status != "running":
            return
        if sim.open_activities and (not sim.open_timers or rng.random() < 0.7):
            key = rng.choice(sorted(sim.open_activities))
            if rng.random() < fail_prob and key.startswith("s:"):
                sim.fail(key, "injected")
            else:
                sim.complete(key, {"k": key})
        elif sim.open_timers:
            sim.advance(max(0.0, min(sim.open_timers.values()) - sim.clock.now()))
        else:
            return


@given(dags(), st.integers(0, 10_000))
def test_steps_start_only_after_all_dependencies_finished(raw, seed):
    d = Definition.from_dict(raw)
    sim = Simulator(d, {})
    drive(sim, random.Random(seed))
    assert sim.status == "completed"
    finished: set[str] = set()
    started: list[str] = []
    for e in sim.history:
        if e.type in (ev.ACTIVITY_SCHEDULED, ev.TIMER_STARTED):
            sid = e.data["key"][2:]
            assert all(dep in finished or d.step(dep).type == "compute" for dep in d.deps[sid]), (sid, finished)
            started.append(sid)
        elif e.type in (ev.ACTIVITY_COMPLETED, ev.TIMER_FIRED):
            finished.add(e.data["key"][2:])
    expected = [s["id"] for s in raw["steps"] if s["type"] != "compute"]
    assert sorted(started) == sorted(expected)  # every step ran exactly once


@given(dags(), st.integers(0, 10_000))
def test_saga_compensates_completed_steps_in_exact_reverse_completion_order(raw, seed):
    d = Definition.from_dict(raw)
    sim = Simulator(d, {})
    rng = random.Random(seed)
    # let a random prefix of work complete, then fail one more activity
    for _ in range(rng.randint(0, 12)):
        acts = [k for k in sorted(sim.open_activities) if k.startswith("s:")]
        if not acts:
            break
        sim.complete(rng.choice(acts), 1)
    acts = [k for k in sorted(sim.open_activities) if k.startswith("s:")]
    if sim.status != "running" or not acts:
        return
    sim.fail(rng.choice(acts))
    completed_order = [e.data["key"][2:] for e in sim.history
                       if e.type == ev.ACTIVITY_COMPLETED and e.data["key"].startswith("s:")]
    # drain compensations (still sequential: exactly one open at a time)
    comp_order = []
    while sim.status == "running":
        comp = [k for k in sim.open_activities if k.startswith("c:")]
        inflight = [k for k in sim.open_activities if k.startswith("s:")]
        if inflight:  # siblings still running after the failure complete late; they are compensated too
            sim.complete(inflight[0], 1)
            completed_order.append(inflight[0][2:])
            continue
        assert len(comp) <= 1
        if not comp:
            break
        comp_order.append(comp[0][2:])
        sim.complete(comp[0])
    expected = [sid for sid in reversed(completed_order) if d.step(sid).compensate]
    assert comp_order == expected
    assert sim.status == "failed"


@st.composite
def scenarios(draw):
    raw = draw(dags(max_steps=7))
    return raw, draw(st.integers(0, 10_000)), draw(st.sampled_from([0.0, 0.2, 0.5])), draw(st.booleans())


@given(scenarios())
def test_replay_of_every_prefix_reproduces_recorded_decisions_and_state(scn):
    raw, seed, fail_prob, do_cancel = scn
    d = Definition.from_dict(raw)
    sim = Simulator(d, {})
    snapshots: dict[int, dict] = {}

    def snap():
        snapshots[len(sim.history)] = project(sim.history).summary()
    snap()
    rng = random.Random(seed)
    for step in range(120):
        if sim.status != "running":
            break
        drive_one(sim, rng, fail_prob, do_cancel and step == 3)
        snap()
    fn = make_workflow(d)
    h = sim.history
    for i in range(1, len(h) + 1):
        prefix = h[:i]
        nxt = h[i] if i < len(h) else None
        if nxt is not None and (nxt.type in ev.COMMAND_EVENTS or nxt.type == ev.DECISION_COMPLETED):
            # cut inside a decision: the server writes a decision atomically, so such prefixes never exist
            if nxt.type != ev.DECISION_COMPLETED or prefix[-1].type == ev.DECISION_COMPLETED:
                continue
        dec = replay(fn, "sim-1", prefix)  # must never raise on a prefix of a valid history
        if prefix[-1].type in ev.INPUT_EVENTS and i >= 2 and prefix[-2].type == ev.DECISION_COMPLETED and nxt is not None:
            # a decision taken on exactly this one input must equal the recorded one
            recorded = []
            for e in h[i:]:
                if e.type == ev.DECISION_COMPLETED:
                    break
                if e.type in ev.COMMAND_EVENTS:
                    recorded.append((e.type, e.data["key"], e.data["fp"]))
            produced = [(c.event_type(), c.key, c.fp) for c in dec.commands]
            if nxt.type == ev.DECISION_COMPLETED or nxt.type in ev.COMMAND_EVENTS:
                assert sorted(produced) == sorted(recorded)
        if i in snapshots:
            assert project(prefix).summary() == snapshots[i]


def drive_one(sim, rng, fail_prob, cancel):
    if cancel:
        sim.cancel("prop")
    elif sim.open_activities and (not sim.open_timers or rng.random() < 0.7):
        key = rng.choice(sorted(sim.open_activities))
        if rng.random() < fail_prob:
            sim.fail(key, "injected")
        else:
            sim.complete(key, {"k": key})
    elif sim.open_timers:
        sim.advance(max(0.0, min(sim.open_timers.values()) - sim.clock.now()))
    else:
        sim.signal("noise", 1)


@given(scenarios())
def test_full_replay_of_final_history_is_idempotent(scn):
    raw, seed, fail_prob, do_cancel = scn
    d = Definition.from_dict(raw)
    sim = Simulator(d, {})
    rng = random.Random(seed)
    for step in range(120):
        if sim.status != "running":
            break
        drive_one(sim, rng, fail_prob, do_cancel and step == 2)
    dec = replay(make_workflow(d), "sim-1", sim.history)
    assert dec.commands == []
    assert dec.closed == (sim.status != "running")

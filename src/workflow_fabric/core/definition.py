"""Typed workflow definitions: parsing, validation, dependency analysis.

A definition is JSON-serialisable. `Definition.from_dict` validates everything
(structure, types, expressions, references, cycles) and raises `DefinitionError`
listing every problem found, so a definition that loads is safe to execute.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from ..errors import DefinitionError, ExpressionError, ValidationFailed
from ..util import canonical_json
from . import schema as schema_mod
from .expr import Template, compile_expr, compile_template
from .retry import RetryPolicy

NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,95}$")
ID_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{0,63}$")
STEP_TYPES = ("activity", "timer", "signal", "approval", "child", "fanout", "compute")
MAX_STEPS = 500
MAX_FANOUT = 10_000
DEFAULT_QUEUE = "default"
DEFAULT_HEARTBEAT = 30.0
_OPTION_KEYS = {"task_queue", "priority", "retry", "timeouts", "capabilities", "concurrency_key", "cost"}
_TIMEOUT_KEYS = {"start_to_close", "schedule_to_close", "heartbeat"}


@dataclass(frozen=True)
class ActivityOptions:
    task_queue: str = DEFAULT_QUEUE
    priority: int = 0
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    start_to_close: float | None = None
    schedule_to_close: float | None = None
    heartbeat: float = DEFAULT_HEARTBEAT
    capabilities: tuple[str, ...] = ()
    concurrency_key: str | None = None
    cost: int = 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "task_queue": self.task_queue, "priority": self.priority, "retry": self.retry.to_dict(),
            "timeouts": {"start_to_close": self.start_to_close, "schedule_to_close": self.schedule_to_close,
                         "heartbeat": self.heartbeat},
            "capabilities": list(self.capabilities), "concurrency_key": self.concurrency_key, "cost": self.cost,
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any] | None, base: "ActivityOptions | None" = None) -> "ActivityOptions":
        """Overlay `d` on `base`; raises ValidationFailed on bad values."""
        base = base or cls()
        d = d or {}
        if not isinstance(d, dict):
            raise ValidationFailed("options must be an object")
        unknown = set(d) - _OPTION_KEYS
        if unknown:
            raise ValidationFailed(f"unknown option(s): {sorted(unknown)}")
        q = d.get("task_queue", base.task_queue)
        if not (isinstance(q, str) and ID_RE.match(q)):
            raise ValidationFailed("task_queue must be a short identifier")
        pr = d.get("priority", base.priority)
        if isinstance(pr, bool) or not isinstance(pr, int) or not -100 <= pr <= 100:
            raise ValidationFailed("priority must be an integer in -100..100")
        retry = RetryPolicy.from_dict(d["retry"]) if "retry" in d else base.retry
        t = d.get("timeouts", {})
        if not isinstance(t, dict) or set(t) - _TIMEOUT_KEYS:
            raise ValidationFailed(f"timeouts must be an object with keys in {sorted(_TIMEOUT_KEYS)}")

        def _t(k: str, dflt: Any) -> Any:
            v = t.get(k, dflt)
            if v is None:
                return None
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 < v <= 31_536_000:
                raise ValidationFailed(f"timeouts.{k} must be a positive number of seconds")
            return float(v)

        caps = d.get("capabilities", list(base.capabilities))
        if not (isinstance(caps, list) and all(isinstance(c, str) and ID_RE.match(c) for c in caps)):
            raise ValidationFailed("capabilities must be a list of identifiers")
        ck = d.get("concurrency_key", base.concurrency_key)
        if ck is not None and not (isinstance(ck, str) and ID_RE.match(ck)):
            raise ValidationFailed("concurrency_key must be an identifier")
        cost = d.get("cost", base.cost)
        if isinstance(cost, bool) or not isinstance(cost, int) or not 1 <= cost <= 100:
            raise ValidationFailed("cost must be an integer in 1..100")
        return cls(q, pr, retry, _t("start_to_close", base.start_to_close),
                   _t("schedule_to_close", base.schedule_to_close),
                   _t("heartbeat", base.heartbeat) or DEFAULT_HEARTBEAT, tuple(sorted(set(caps))), ck, cost)


@dataclass
class Compensation:
    activity: str
    input: Any = None  # template source; None means "pass the step's result"
    options: dict[str, Any] = field(default_factory=dict)


@dataclass
class Step:
    id: str
    type: str
    after: tuple[str, ...] = ()
    when: str | None = None
    on_failure: str = "fail"  # fail | continue
    # activity / child / fanout body
    activity: str | None = None
    workflow: str | None = None
    version: int | None = None
    input: Any = None
    options: dict[str, Any] = field(default_factory=dict)  # raw option overrides
    compensate: Compensation | None = None
    # timer / signal / approval
    duration: Any = None
    signal: str | None = None
    timeout: float | None = None
    on_timeout: str | None = None
    approvers: tuple[str, ...] = ()
    reject_policy: str = "continue"
    # fanout
    items: Any = None
    max_concurrency: int = 10
    on_item_failure: str = "fail"
    body: dict[str, Any] | None = None  # normalised body: {type, activity|workflow, input, options, compensate}
    # compute
    value: Any = None


@dataclass
class Definition:
    name: str
    version: int
    steps: list[Step]
    description: str = ""
    input_schema: dict[str, Any] = field(default_factory=lambda: {"type": "any"})
    output: Any = None
    defaults: dict[str, Any] = field(default_factory=dict)
    failure_policy: str = "compensate"  # compensate | fail
    cancel_policy: str = "compensate"  # compensate | none
    execution_timeout: float | None = None

    # derived (populated by validate)
    _index: dict[str, Step] = field(default_factory=dict, repr=False, compare=False)
    deps: dict[str, tuple[str, ...]] = field(default_factory=dict, repr=False, compare=False)
    topo: tuple[str, ...] = field(default=(), repr=False, compare=False)
    _tpl: dict[tuple[str, str], Template] = field(default_factory=dict, repr=False, compare=False)
    base_options: ActivityOptions = field(default_factory=ActivityOptions, repr=False, compare=False)

    # ---- construction ----------------------------------------------------
    @classmethod
    def from_dict(cls, raw: Any) -> "Definition":
        problems: list[str] = []
        d = _parse(raw, problems)
        if d is not None:
            d._analyse(problems)
        if problems or d is None:
            raise DefinitionError(problems or ["invalid definition"])
        return d

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "name": self.name, "version": self.version, "description": self.description,
            "input_schema": self.input_schema, "defaults": self.defaults,
            "failure_policy": self.failure_policy, "cancel_policy": self.cancel_policy,
            "steps": [_step_to_dict(s) for s in self.steps],
        }
        if self.output is not None:
            out["output"] = self.output
        if self.execution_timeout is not None:
            out["execution_timeout"] = self.execution_timeout
        return out

    def canonical(self) -> str:
        return canonical_json(self.to_dict())

    # ---- access ----------------------------------------------------------
    def step(self, step_id: str) -> Step:
        return self._index[step_id]

    def template(self, step_id: str, fld: str) -> Template:
        return self._tpl[(step_id, fld)]

    def options_for(self, raw: dict[str, Any] | None) -> ActivityOptions:
        return ActivityOptions.from_dict(raw, self.base_options)

    def levels(self) -> list[list[str]]:
        """Parallel waves: each wave's steps depend only on earlier waves."""
        depth: dict[str, int] = {}
        for sid in self.topo:
            depth[sid] = 1 + max((depth[d] for d in self.deps[sid]), default=-1)
        out: list[list[str]] = [[] for _ in range(max(depth.values(), default=-1) + 1)]
        for sid in self.topo:
            out[depth[sid]].append(sid)
        return out

    # ---- analysis --------------------------------------------------------
    def _analyse(self, problems: list[str]) -> None:
        self._index = {s.id: s for s in self.steps}
        try:
            self.base_options = ActivityOptions.from_dict(self.defaults)
        except ValidationFailed as e:
            problems.append(f"defaults: {e.message}")
        names = {"input", "steps"}
        for s in self.steps:
            self._compile_step(s, names, problems)
        if self.output is not None:
            self._compile(("$output", "output"), self.output, names, problems)
        deps: dict[str, set[str]] = {}
        for s in self.steps:
            dd = set(s.after)
            for key, tpl in self._tpl.items():
                if key[0] == s.id and key[1] in _EXEC_FIELDS:
                    dd |= tpl.step_refs
            if (s.id, "when") in self._tpl:
                dd |= self._tpl[(s.id, "when")].step_refs
            for ref in sorted(dd):
                if ref not in self._index:
                    problems.append(f"step {s.id!r} references unknown step {ref!r}")
            if s.id in dd:
                problems.append(f"step {s.id!r} depends on itself")
            deps[s.id] = {r for r in dd if r in self._index and r != s.id}
        for s in self.steps:  # compensation templates may only name real steps
            for key, tpl in self._tpl.items():
                if key[0] == s.id and key[1] not in _EXEC_FIELDS and key[1] != "when":
                    for ref in tpl.step_refs:
                        if ref not in self._index:
                            problems.append(f"step {s.id!r} {key[1]} references unknown step {ref!r}")
        for ref in (self._tpl[("$output", "output")].step_refs if ("$output", "output") in self._tpl else set()):
            if ref not in self._index:
                problems.append(f"output references unknown step {ref!r}")
        order = {s.id: i for i, s in enumerate(self.steps)}
        self.deps = {sid: tuple(sorted(ds, key=order.__getitem__)) for sid, ds in deps.items()}
        topo, cycle = topological_order(list(order), self.deps)
        if cycle:
            problems.append("dependency cycle: " + " -> ".join(cycle))
        else:
            self.topo = tuple(topo)

    def _compile(self, key: tuple[str, str], value: Any, names: set[str], problems: list[str]) -> None:
        try:
            self._tpl[key] = compile_template(value, names)
        except ExpressionError as e:
            problems.append(f"{key[0]}.{key[1]}: {e.message}")

    def _compile_step(self, s: Step, names: set[str], problems: list[str]) -> None:
        where = f"step {s.id!r}"
        if s.when is not None:
            try:
                e = compile_expr(s.when, names)
                self._tpl[(s.id, "when")] = Template(None, [e])
            except ExpressionError as ex:
                problems.append(f"{where} when: {ex.message}")
        if s.type in ("activity", "child"):
            self._compile((s.id, "input"), s.input if s.input is not None else {}, names, problems)
            self._check_options(where, s.options, problems)
            if s.compensate:
                self._compile((s.id, "compensate"),
                              s.compensate.input if s.compensate.input is not None else {"$expr": "result"},
                              names | {"result"}, problems)
                self._check_options(where + " compensate", s.compensate.options, problems)
        elif s.type == "timer":
            self._compile((s.id, "duration"), s.duration, names, problems)
        elif s.type == "compute":
            self._compile((s.id, "value"), s.value, names, problems)
        elif s.type == "fanout":
            self._compile((s.id, "items"), s.items, names, problems)
            b = s.body or {}
            self._compile((s.id, "body_input"), b.get("input", {"$expr": "item"}), names | {"item", "index"}, problems)
            self._check_options(where + " body", b.get("options", {}), problems)
            if b.get("compensate"):
                self._compile((s.id, "body_compensate"), b["compensate"].get("input", {"$expr": "result"}),
                              names | {"item", "index", "result"}, problems)

    def _check_options(self, where: str, raw: dict[str, Any], problems: list[str]) -> None:
        try:
            ActivityOptions.from_dict(raw, self.base_options)
        except ValidationFailed as e:
            problems.append(f"{where}: {e.message}")


# Template fields evaluated at execution time (they create dependencies).
_EXEC_FIELDS = {"input", "duration", "value", "items", "body_input"}


def topological_order(nodes: list[str], deps: dict[str, tuple[str, ...] | set[str]]) -> tuple[list[str], list[str]]:
    """Kahn's algorithm, stable w.r.t. `nodes` order. Returns (order, cycle).

    `cycle` is empty on success, otherwise one concrete cycle as a node path
    that starts and ends on the same node.
    """
    indeg = {n: len([d for d in deps.get(n, ()) if d in deps or d in nodes]) for n in nodes}
    users: dict[str, list[str]] = {n: [] for n in nodes}
    for n in nodes:
        for d in deps.get(n, ()):
            users[d].append(n)
    ready = [n for n in nodes if indeg[n] == 0]
    order: list[str] = []
    pos = {n: i for i, n in enumerate(nodes)}
    while ready:
        ready.sort(key=pos.__getitem__)
        n = ready.pop(0)
        order.append(n)
        for u in users[n]:
            indeg[u] -= 1
            if indeg[u] == 0:
                ready.append(u)
    if len(order) == len(nodes):
        return order, []
    remaining = {n for n in nodes if n not in set(order)}
    # Every remaining node has a remaining predecessor, so walking predecessors must loop.
    cur = min(remaining, key=pos.__getitem__)
    seen: dict[str, int] = {}
    path: list[str] = []
    while cur not in seen:
        seen[cur] = len(path)
        path.append(cur)
        cur = next(d for d in deps[cur] if d in remaining)
    cyc = path[seen[cur]:] + [cur]
    cyc.reverse()  # predecessor walk is reverse of dependency direction
    return [], cyc


# ---- parsing ---------------------------------------------------------------

_ROOT_KEYS = {"name", "version", "description", "input_schema", "output", "defaults", "failure_policy",
              "cancel_policy", "execution_timeout", "steps"}
_COMMON = {"id", "type", "after", "when", "on_failure"}
_STEP_KEYS = {
    "activity": _COMMON | {"activity", "input", "compensate"} | _OPTION_KEYS,
    "timer": _COMMON | {"duration"},
    "signal": _COMMON | {"signal", "timeout", "on_timeout"},
    "approval": _COMMON | {"approvers", "timeout", "on_timeout", "reject_policy"},
    "child": _COMMON | {"workflow", "version", "input", "compensate"} | _OPTION_KEYS,
    "fanout": _COMMON | {"items", "body", "max_concurrency", "on_item_failure"},
    "compute": _COMMON | {"value"},
}
_BODY_KEYS = {"type", "activity", "workflow", "version", "input", "compensate"} | _OPTION_KEYS


def _num(v: Any, what: str, problems: list[str], *, lo: float = 0, hi: float = 31_536_000) -> float | None:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not lo <= v <= hi:
        problems.append(f"{what} must be a number in {lo}..{hi}")
        return None
    return float(v)


def _parse_comp(raw: Any, where: str, problems: list[str]) -> Compensation | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        raw = {"activity": raw}
    if not isinstance(raw, dict) or not isinstance(raw.get("activity"), str) or not raw["activity"]:
        problems.append(f"{where}: compensate needs an activity name")
        return None
    extra = set(raw) - {"activity", "input"} - _OPTION_KEYS
    if extra:
        problems.append(f"{where}: unknown compensate key(s) {sorted(extra)}")
    opts = {k: v for k, v in raw.items() if k in _OPTION_KEYS}
    return Compensation(raw["activity"], raw.get("input"), opts)


def _parse(raw: Any, problems: list[str]) -> Definition | None:
    if not isinstance(raw, dict):
        problems.append("definition must be a JSON object")
        return None
    for k in sorted(set(raw) - _ROOT_KEYS):
        problems.append(f"unknown top-level key {k!r}")
    name, version = raw.get("name"), raw.get("version")
    if not (isinstance(name, str) and NAME_RE.match(name)):
        problems.append("name must match " + NAME_RE.pattern)
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        problems.append("version must be an integer >= 1")
    sch = raw.get("input_schema", {"type": "any"})
    problems += schema_mod.check_schema(sch, "input_schema")
    defaults = raw.get("defaults", {})
    if not isinstance(defaults, dict):
        problems.append("defaults must be an object")
        defaults = {}
    fp = raw.get("failure_policy", "compensate")
    cp = raw.get("cancel_policy", "compensate")
    if fp not in ("compensate", "fail"):
        problems.append("failure_policy must be 'compensate' or 'fail'")
    if cp not in ("compensate", "none"):
        problems.append("cancel_policy must be 'compensate' or 'none'")
    et = raw.get("execution_timeout")
    if et is not None:
        et = _num(et, "execution_timeout", problems, lo=0.001)
    desc = raw.get("description", "")
    if not isinstance(desc, str):
        problems.append("description must be a string")
        desc = ""
    raw_steps = raw.get("steps")
    if not isinstance(raw_steps, list) or not raw_steps:
        problems.append("steps must be a non-empty list")
        raw_steps = []
    if len(raw_steps) > MAX_STEPS:
        problems.append(f"at most {MAX_STEPS} steps are allowed")
        raw_steps = raw_steps[:MAX_STEPS]
    steps: list[Step] = []
    seen: set[str] = set()
    for i, rs in enumerate(raw_steps):
        s = _parse_step(rs, i, problems)
        if s is None:
            continue
        if s.id in seen:
            problems.append(f"duplicate step id {s.id!r}")
            continue
        seen.add(s.id)
        steps.append(s)
    if problems:
        return None
    return Definition(name, version, steps, desc, sch, raw.get("output"), defaults, fp, cp, et)  # type: ignore[arg-type]


def _parse_step(rs: Any, i: int, problems: list[str]) -> Step | None:
    if not isinstance(rs, dict):
        problems.append(f"steps[{i}] must be an object")
        return None
    sid, typ = rs.get("id"), rs.get("type")
    if not (isinstance(sid, str) and ID_RE.match(sid)):
        problems.append(f"steps[{i}].id must match {ID_RE.pattern}")
        return None
    where = f"step {sid!r}"
    if typ not in STEP_TYPES:
        problems.append(f"{where}: type must be one of {list(STEP_TYPES)}")
        return None
    for k in sorted(set(rs) - _STEP_KEYS[typ]):
        problems.append(f"{where}: unknown key {k!r} for type {typ}")
    after = rs.get("after", [])
    if not (isinstance(after, list) and all(isinstance(a, str) for a in after)):
        problems.append(f"{where}: after must be a list of step ids")
        after = []
    when = rs.get("when")
    if when is not None and not isinstance(when, str):
        problems.append(f"{where}: when must be an expression string")
        when = None
    onf = rs.get("on_failure", "fail")
    if onf not in ("fail", "continue"):
        problems.append(f"{where}: on_failure must be 'fail' or 'continue'")
    s = Step(sid, typ, tuple(dict.fromkeys(after)), when, onf)
    opts = {k: v for k, v in rs.items() if k in _OPTION_KEYS}
    if typ == "activity":
        if not (isinstance(rs.get("activity"), str) and rs["activity"]):
            problems.append(f"{where}: activity name required")
        s.activity, s.input, s.options = rs.get("activity"), rs.get("input"), opts
        s.compensate = _parse_comp(rs.get("compensate"), where, problems)
    elif typ == "child":
        if not (isinstance(rs.get("workflow"), str) and NAME_RE.match(rs["workflow"])):
            problems.append(f"{where}: workflow name required")
        v = rs.get("version")
        if v is not None and (isinstance(v, bool) or not isinstance(v, int) or v < 1):
            problems.append(f"{where}: version must be an integer >= 1")
        s.workflow, s.version, s.input, s.options = rs.get("workflow"), v, rs.get("input"), opts
        s.compensate = _parse_comp(rs.get("compensate"), where, problems)
    elif typ == "timer":
        if "duration" not in rs:
            problems.append(f"{where}: duration required")
        elif not isinstance(rs["duration"], dict):
            _num(rs["duration"], f"{where}: duration", problems)
        s.duration = rs.get("duration")
    elif typ == "signal":
        if not (isinstance(rs.get("signal"), str) and ID_RE.match(rs["signal"])):
            problems.append(f"{where}: signal name required")
        s.signal = rs.get("signal")
        s.timeout = _timeout(rs, where, problems)
        s.on_timeout = rs.get("on_timeout", "fail")
        if s.on_timeout not in ("fail", "continue"):
            problems.append(f"{where}: on_timeout must be 'fail' or 'continue'")
    elif typ == "approval":
        ap = rs.get("approvers", [])
        if not (isinstance(ap, list) and all(isinstance(a, str) and ID_RE.match(a) for a in ap)):
            problems.append(f"{where}: approvers must be a list of identifiers")
            ap = []
        s.approvers = tuple(ap)
        s.timeout = _timeout(rs, where, problems)
        s.on_timeout = rs.get("on_timeout", "reject")
        if s.on_timeout not in ("reject", "approve", "fail"):
            problems.append(f"{where}: on_timeout must be reject, approve or fail")
        s.reject_policy = rs.get("reject_policy", "continue")
        if s.reject_policy not in ("continue", "fail"):
            problems.append(f"{where}: reject_policy must be continue or fail")
    elif typ == "compute":
        if "value" not in rs:
            problems.append(f"{where}: value required")
        s.value = rs.get("value")
    elif typ == "fanout":
        if "items" not in rs:
            problems.append(f"{where}: items required")
        s.items = rs.get("items")
        mc = rs.get("max_concurrency", 10)
        if isinstance(mc, bool) or not isinstance(mc, int) or not 1 <= mc <= 1000:
            problems.append(f"{where}: max_concurrency must be an integer in 1..1000")
            mc = 10
        s.max_concurrency = mc
        s.on_item_failure = rs.get("on_item_failure", "fail")
        if s.on_item_failure not in ("fail", "continue"):
            problems.append(f"{where}: on_item_failure must be fail or continue")
        s.body = _parse_body(rs.get("body"), where, problems)
    return s


def _timeout(rs: dict[str, Any], where: str, problems: list[str]) -> float | None:
    t = rs.get("timeout")
    return None if t is None else _num(t, f"{where}: timeout", problems, lo=0.001)


def _parse_body(b: Any, where: str, problems: list[str]) -> dict[str, Any] | None:
    if not isinstance(b, dict):
        problems.append(f"{where}: fanout body must be an object")
        return None
    for k in sorted(set(b) - _BODY_KEYS):
        problems.append(f"{where}: unknown body key {k!r}")
    t = b.get("type", "activity")
    if t == "activity" and not (isinstance(b.get("activity"), str) and b["activity"]):
        problems.append(f"{where}: body activity name required")
    elif t == "child" and not (isinstance(b.get("workflow"), str) and NAME_RE.match(b["workflow"])):
        problems.append(f"{where}: body workflow name required")
    elif t not in ("activity", "child"):
        problems.append(f"{where}: body type must be activity or child")
    comp = _parse_comp(b.get("compensate"), where + " body", problems)
    out = {k: b[k] for k in ("activity", "workflow", "version", "input") if k in b}
    out["type"] = t
    out["options"] = {k: v for k, v in b.items() if k in _OPTION_KEYS}
    if comp:
        out["compensate"] = {"activity": comp.activity, "options": comp.options}
        if comp.input is not None:
            out["compensate"]["input"] = comp.input
    return out


def _step_to_dict(s: Step) -> dict[str, Any]:
    d: dict[str, Any] = {"id": s.id, "type": s.type}
    if s.after:
        d["after"] = list(s.after)
    if s.when is not None:
        d["when"] = s.when
    if s.on_failure != "fail":
        d["on_failure"] = s.on_failure
    if s.type == "activity":
        d["activity"] = s.activity
        if s.input is not None:
            d["input"] = s.input
        d.update(s.options)
    elif s.type == "child":
        d["workflow"] = s.workflow
        if s.version is not None:
            d["version"] = s.version
        if s.input is not None:
            d["input"] = s.input
        d.update(s.options)
    elif s.type == "timer":
        d["duration"] = s.duration
    elif s.type == "signal":
        d["signal"] = s.signal
        if s.timeout is not None:
            d["timeout"] = s.timeout
        d["on_timeout"] = s.on_timeout
    elif s.type == "approval":
        d["approvers"] = list(s.approvers)
        if s.timeout is not None:
            d["timeout"] = s.timeout
        d["on_timeout"] = s.on_timeout
        d["reject_policy"] = s.reject_policy
    elif s.type == "compute":
        d["value"] = s.value
    elif s.type == "fanout":
        d["items"] = s.items
        d["max_concurrency"] = s.max_concurrency
        d["on_item_failure"] = s.on_item_failure
        b = dict(s.body or {})
        opts = b.pop("options", {})
        b.update(opts)
        if "compensate" in b:
            c = dict(b["compensate"])
            c.update(c.pop("options", {}))
            b["compensate"] = c
        d["body"] = b
    if s.compensate:
        c: dict[str, Any] = {"activity": s.compensate.activity}
        if s.compensate.input is not None:
            c["input"] = s.compensate.input
        c.update(s.compensate.options)
        d["compensate"] = c
    return d

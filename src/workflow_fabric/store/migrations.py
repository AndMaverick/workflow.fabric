"""Ordered, append-only schema migrations. Never edit a released migration."""

from __future__ import annotations

MIGRATIONS: list[tuple[int, str, str]] = [
    (1, "core", """
CREATE TABLE tenants(
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    weight REAL NOT NULL DEFAULT 1.0 CHECK (weight > 0),
    quotas TEXT NOT NULL DEFAULT '{}',
    disabled INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL
);
CREATE TABLE definitions(
    tenant TEXT NOT NULL REFERENCES tenants(id),
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    body TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','deprecated')),
    created_at REAL NOT NULL,
    PRIMARY KEY (tenant, name, version)
);
CREATE TABLE executions(
    tenant TEXT NOT NULL REFERENCES tenants(id),
    id TEXT NOT NULL,
    workflow TEXT NOT NULL,
    version INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running','completed','failed','cancelled','terminated','timed_out')),
    input TEXT,
    result TEXT,
    error TEXT,
    created_at REAL NOT NULL,
    closed_at REAL,
    deadline REAL,
    parent_id TEXT,
    parent_key TEXT,
    task_queue TEXT NOT NULL DEFAULT 'default',
    priority INTEGER NOT NULL DEFAULT 0,
    paused INTEGER NOT NULL DEFAULT 0,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    pending INTEGER NOT NULL DEFAULT 0,
    stuck TEXT,
    trace_id TEXT,
    event_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX idx_exec_list ON executions(tenant, created_at, id);
CREATE INDEX idx_exec_status ON executions(tenant, status, created_at);
CREATE INDEX idx_exec_deadline ON executions(deadline) WHERE status = 'running' AND deadline IS NOT NULL;
CREATE INDEX idx_exec_parent ON executions(tenant, parent_id) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_exec_pending ON executions(pending) WHERE pending = 1 AND status = 'running';
CREATE TABLE events(
    tenant TEXT NOT NULL,
    exec_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    type TEXT NOT NULL,
    ts REAL NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (tenant, exec_id, seq),
    FOREIGN KEY (tenant, exec_id) REFERENCES executions(tenant, id)
) WITHOUT ROWID;
CREATE TABLE tasks(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant TEXT NOT NULL,
    exec_id TEXT NOT NULL,
    key TEXT NOT NULL,
    activity TEXT NOT NULL,
    queue TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0,
    cost INTEGER NOT NULL DEFAULT 1,
    capabilities TEXT NOT NULL DEFAULT '[]',
    concurrency_key TEXT,
    input TEXT,
    state TEXT NOT NULL CHECK (state IN ('queued','leased','done','failed','cancelled')),
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    retry TEXT NOT NULL,
    available_at REAL NOT NULL,
    enqueued_at REAL NOT NULL,
    lease_owner TEXT,
    lease_expires REAL,
    heartbeat_timeout REAL NOT NULL,
    start_to_close REAL,
    started_at REAL,
    schedule_deadline REAL,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    heartbeat_details TEXT,
    last_error TEXT,
    FOREIGN KEY (tenant, exec_id) REFERENCES executions(tenant, id),
    UNIQUE (tenant, exec_id, key)
);
CREATE INDEX idx_tasks_dispatch ON tasks(state, tenant, queue, available_at, priority, id);
CREATE INDEX idx_tasks_lease ON tasks(lease_expires) WHERE state = 'leased';
CREATE INDEX idx_tasks_exec ON tasks(tenant, exec_id, state);
CREATE INDEX idx_tasks_owner ON tasks(lease_owner) WHERE state = 'leased';
CREATE TABLE timers(
    tenant TEXT NOT NULL,
    exec_id TEXT NOT NULL,
    key TEXT NOT NULL,
    fire_at REAL NOT NULL,
    PRIMARY KEY (tenant, exec_id, key),
    FOREIGN KEY (tenant, exec_id) REFERENCES executions(tenant, id)
) WITHOUT ROWID;
CREATE INDEX idx_timers_due ON timers(fire_at);
CREATE TABLE workers(
    tenant TEXT NOT NULL,
    id TEXT NOT NULL,
    queues TEXT NOT NULL,
    capabilities TEXT NOT NULL,
    slots INTEGER NOT NULL,
    registered_at REAL NOT NULL,
    last_seen REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'active',
    PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE TABLE sched_state(
    tenant TEXT PRIMARY KEY,
    pass REAL NOT NULL DEFAULT 0
);
CREATE TABLE sched_global(
    id INTEGER PRIMARY KEY CHECK (id = 1),
    vtime REAL NOT NULL DEFAULT 0
);
INSERT INTO sched_global(id, vtime) VALUES (1, 0);
CREATE TABLE concurrency_limits(
    tenant TEXT NOT NULL,
    key TEXT NOT NULL,
    max_concurrent INTEGER NOT NULL CHECK (max_concurrent >= 0),
    PRIMARY KEY (tenant, key)
) WITHOUT ROWID;
CREATE TABLE queue_controls(
    tenant TEXT NOT NULL,
    queue TEXT NOT NULL,
    paused INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant, queue)
) WITHOUT ROWID;
CREATE TABLE signal_dedupe(
    tenant TEXT NOT NULL,
    exec_id TEXT NOT NULL,
    dedupe_id TEXT NOT NULL,
    PRIMARY KEY (tenant, exec_id, dedupe_id)
) WITHOUT ROWID;
"""),
    (2, "auth_and_schedules", """
CREATE TABLE tokens(
    id TEXT PRIMARY KEY,
    token_hash TEXT NOT NULL UNIQUE,
    tenant TEXT,
    roles TEXT NOT NULL,
    name TEXT NOT NULL,
    created_at REAL NOT NULL,
    expires_at REAL,
    revoked INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE schedules(
    tenant TEXT NOT NULL REFERENCES tenants(id),
    id TEXT NOT NULL,
    workflow TEXT NOT NULL,
    version INTEGER,
    input TEXT,
    cron TEXT,
    every REAL,
    overlap TEXT NOT NULL DEFAULT 'skip' CHECK (overlap IN ('skip','allow')),
    paused INTEGER NOT NULL DEFAULT 0,
    next_fire REAL NOT NULL,
    last_fire REAL,
    last_execution TEXT,
    fired INTEGER NOT NULL DEFAULT 0,
    missed INTEGER NOT NULL DEFAULT 0,
    skipped_overlap INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX idx_sched_due ON schedules(next_fire) WHERE paused = 0;
"""),
    (3, "integration", """
CREATE TABLE hooks(
    tenant TEXT NOT NULL REFERENCES tenants(id),
    id TEXT NOT NULL,
    secrets TEXT NOT NULL,
    action TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE TABLE triggers(
    tenant TEXT NOT NULL REFERENCES tenants(id),
    id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    filter TEXT,
    workflow TEXT NOT NULL,
    version INTEGER,
    input TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX idx_events_markers ON events(tenant, type, exec_id) WHERE type = 'MarkerRecorded';
CREATE TABLE event_deliveries(
    tenant TEXT NOT NULL,
    source TEXT NOT NULL,
    event_id TEXT NOT NULL,
    received_at REAL NOT NULL,
    PRIMARY KEY (tenant, source, event_id)
) WITHOUT ROWID;
"""),
    (4, "audit", """
CREATE TABLE audit(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    tenant TEXT,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    target TEXT,
    request_id TEXT,
    detail TEXT
);
CREATE INDEX idx_audit_tenant_ts ON audit(tenant, ts);
"""),
]

LATEST = MIGRATIONS[-1][0]

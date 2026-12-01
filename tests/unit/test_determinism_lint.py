from workflow_fabric.core.determinism import lint, lint_source


def good(ctx, input):
    a = yield ctx.activity("x", {"n": ctx.now()})
    for k in sorted({1, 2}):
        a += k
    return a


def bad_time(ctx, input):
    import time
    return time.time()


def bad_random(ctx, input):
    return random.random()  # noqa: F821


def bad_dt(ctx, input):
    return datetime.now()  # noqa: F821


def bad_set_iter(ctx, input):
    return [x for x in set(input)]


def bad_open(ctx, input):
    return open("/etc/passwd").read()


def bad_global(ctx, input):
    global counter
    counter = 1


def test_clean_workflow_passes():
    assert lint(good) == []


def test_violations_are_reported_with_lines():
    for fn, frag in [(bad_time, "time"), (bad_random, "random"), (bad_dt, "wall clock"),
                     (bad_set_iter, "set"), (bad_open, "open"), (bad_global, "global")]:
        out = lint(fn)
        assert out and any(frag in p for p in out), (fn.__name__, out)
        assert all(p.startswith("line ") for p in out)


def test_async_and_unparsable_source():
    assert lint_source("async def f():\n  await x") != []
    assert lint_source("def (") != []
    assert lint(len) == ["source unavailable: cannot verify determinism contract"]

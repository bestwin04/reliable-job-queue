from jobqueue import Worker
from jobqueue.queue import DEAD, DONE


def test_runs_handler_and_completes(q):
    jid = q.enqueue("add", [2, 3])
    w = Worker(q, {"add": lambda p: sum(p)})
    assert w.run_once() is True
    j = q.get(jid)
    assert j.status == DONE and j.result == 5

def test_idle_returns_false(q):
    assert Worker(q, {}).run_once() is False

def test_handler_exception_triggers_retry_then_dead(q, clock):
    jid = q.enqueue("bad", max_attempts=2)
    w = Worker(q, {"bad": lambda p: 1 / 0})
    w.run_once()
    assert q.get(jid).status == "pending" and "ZeroDivisionError" in q.get(jid).last_error
    clock.advance(10)
    w.run_once()
    assert q.get(jid).status == DEAD

def test_flaky_handler_succeeds_on_retry(q, clock):
    calls = {"n": 0}
    def flaky(_):
        calls["n"] += 1
        if calls["n"] < 3:
            raise RuntimeError("transient")
        return "ok"
    jid = q.enqueue("flaky", max_attempts=5)
    w = Worker(q, {"flaky": flaky})
    for _ in range(3):
        w.run_once(); clock.advance(100)
    j = q.get(jid)
    assert j.status == DONE and j.result == "ok" and j.attempts == 3

def test_unknown_handler_fails_job(q):
    jid = q.enqueue("ghost", max_attempts=1)
    Worker(q, {}).run_once()
    j = q.get(jid)
    assert j.status == DEAD and "no handler" in j.last_error

def test_non_serialisable_result_handled(q):
    jid = q.enqueue("t", max_attempts=1)
    Worker(q, {"t": lambda p: {1, 2}}).run_once()
    assert q.get(jid).status == DEAD

def test_drain_processes_all_in_priority_order(q):
    order = []
    for i, pr in enumerate([1, 5, 3]):
        q.enqueue("t", i, priority=pr)
    n = Worker(q, {"t": order.append}).drain()
    assert n == 3 and order == [1, 2, 0]

def test_drain_ignores_delayed(q):
    q.enqueue("t", delay=100)
    assert Worker(q, {"t": lambda p: None}).drain() == 0

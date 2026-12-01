import pytest
from jobqueue.queue import DONE, DEAD, PENDING, RUNNING


def test_enqueue_and_claim(q):
    jid = q.enqueue("email", {"to": "a@b.c"})
    job = q.claim()
    assert job.id == jid and job.payload == {"to": "a@b.c"} and job.status == RUNNING and job.attempts == 1

def test_claim_empty_returns_none(q):
    assert q.claim() is None

def test_fifo_within_same_priority(q):
    a, b, c = (q.enqueue("t", i) for i in range(3))
    assert [q.claim().id for _ in range(3)] == [a, b, c]

def test_higher_priority_first(q):
    low = q.enqueue("t", priority=0)
    high = q.enqueue("t", priority=10)
    assert q.claim().id == high and q.claim().id == low

def test_delay_respected(q, clock):
    q.enqueue("t", delay=60)
    assert q.claim() is None
    clock.advance(59); assert q.claim() is None
    clock.advance(1); assert q.claim() is not None

def test_complete_stores_result(q):
    jid = q.enqueue("t")
    q.claim()
    q.complete(jid, {"ok": True})
    j = q.get(jid)
    assert j.status == DONE and j.result == {"ok": True}

def test_cannot_claim_done_job_again(q):
    jid = q.enqueue("t"); q.claim(); q.complete(jid)
    assert q.claim() is None

def test_complete_requires_running(q):
    jid = q.enqueue("t")
    with pytest.raises(ValueError):
        q.complete(jid)

# --- retries / backoff / dead letter ---
def test_fail_schedules_retry_with_backoff(q, clock):
    jid = q.enqueue("t", max_attempts=3)
    q.claim()
    assert q.fail(jid, "boom") == PENDING
    assert q.claim() is None            # not ready: backoff 2s
    clock.advance(2)
    assert q.claim().attempts == 2

def test_backoff_is_exponential(q, clock):
    jid = q.enqueue("t", max_attempts=5)
    delays = []
    for _ in range(3):
        q.claim()
        q.fail(jid, "x")
        delays.append(q.get(jid).run_at - clock())
        clock.advance(1000)
    assert delays == [2.0, 4.0, 8.0]

def test_backoff_capped(tmp_path, clock):
    from jobqueue import JobQueue
    q = JobQueue(str(tmp_path / "c.db"), clock=clock, backoff_base=100, backoff_cap=150)
    jid = q.enqueue("t", max_attempts=5)
    for _ in range(3):
        q.claim(); q.fail(jid, "x"); clock.advance(1000)
    assert q.get(jid).run_at - clock() <= 0  # last retry already ready
    q.claim(); q.fail(jid, "x")
    assert q.get(jid).run_at - clock() == 150

def test_dead_after_max_attempts(q, clock):
    jid = q.enqueue("t", max_attempts=2)
    q.claim(); assert q.fail(jid, "e1") == PENDING
    clock.advance(10)
    q.claim(); assert q.fail(jid, "e2") == DEAD
    j = q.get(jid)
    assert j.status == DEAD and j.last_error == "e2"
    assert q.claim() is None

def test_requeue_dead(q):
    jid = q.enqueue("t", max_attempts=1)
    q.claim(); q.fail(jid, "x")
    q.requeue_dead(jid)
    j = q.claim()
    assert j.id == jid and j.attempts == 1

def test_requeue_non_dead_rejected(q):
    jid = q.enqueue("t")
    with pytest.raises(ValueError):
        q.requeue_dead(jid)

def test_fail_requires_running(q):
    jid = q.enqueue("t")
    with pytest.raises(ValueError):
        q.fail(jid, "x")

# --- leases ---
def test_expired_lease_is_reclaimed(q, clock):
    jid = q.enqueue("t", max_attempts=3)
    q.claim(lease_seconds=10)               # worker crashes, never completes
    assert q.claim() is None                # lease still valid
    clock.advance(10)
    again = q.claim()
    assert again.id == jid and again.attempts == 2

def test_expired_lease_on_last_attempt_goes_dead(q, clock):
    jid = q.enqueue("t", max_attempts=1)
    q.claim(lease_seconds=5)
    clock.advance(5)
    assert q.claim() is None
    assert q.get(jid).status == DEAD

# --- validation / admin ---
@pytest.mark.parametrize("kwargs", [{"max_attempts": 0}, {"delay": -1}])
def test_enqueue_validation(q, kwargs):
    with pytest.raises(ValueError):
        q.enqueue("t", **kwargs)

def test_empty_name_rejected(q):
    with pytest.raises(ValueError):
        q.enqueue("")

def test_non_serialisable_payload(q):
    with pytest.raises(TypeError):
        q.enqueue("t", {1, 2})

def test_bad_lease(q):
    with pytest.raises(ValueError):
        q.claim(lease_seconds=0)

def test_get_unknown(q):
    with pytest.raises(KeyError):
        q.get(999)

def test_stats(q):
    a = q.enqueue("t"); q.enqueue("t"); q.enqueue("t", max_attempts=1)
    q.claim(); q.complete(a)
    j = q.claim()  # second job -> running
    assert q.stats() == {"pending": 1, "running": 1, "done": 1, "dead": 0}
    q.fail(j.id, "x")
    assert q.stats()["pending"] == 2

def test_persistence_across_instances(tmp_path, clock):
    from jobqueue import JobQueue
    p = str(tmp_path / "p.db")
    JobQueue(p, clock=clock).enqueue("t", 1)
    assert JobQueue(p, clock=clock).claim().payload == 1

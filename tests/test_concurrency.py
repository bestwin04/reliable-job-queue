import threading
from collections import Counter

from jobqueue import JobQueue, Worker


def test_no_job_claimed_twice_under_contention(tmp_path):
    q = JobQueue(str(tmp_path / "c.db"))
    n_jobs = 60
    ids = {q.enqueue("t", i) for i in range(n_jobs)}
    claimed, lock = [], threading.Lock()

    def worker():
        mine = JobQueue(q.path)
        while (job := mine.claim(lease_seconds=60)) is not None:
            with lock:
                claimed.append(job.id)
            mine.complete(job.id)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    [t.start() for t in threads]; [t.join() for t in threads]

    counts = Counter(claimed)
    assert set(counts) == ids
    assert all(c == 1 for c in counts.values()), "a job was handed to two workers"
    assert q.stats()["done"] == n_jobs

def test_concurrent_enqueue_all_persisted(tmp_path):
    q = JobQueue(str(tmp_path / "e.db"))
    def producer(k):
        for i in range(25):
            JobQueue(q.path).enqueue("t", [k, i])
    ts = [threading.Thread(target=producer, args=(k,)) for k in range(4)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert q.stats()["pending"] == 100

def test_run_forever_stops(tmp_path):
    q = JobQueue(str(tmp_path / "f.db"))
    out = []
    q.enqueue("t", 1)
    stop = threading.Event()
    w = Worker(q, {"t": lambda p: (out.append(p), stop.set())})
    th = threading.Thread(target=w.run_forever, args=(stop, 0.01))
    th.start(); th.join(timeout=5)
    assert not th.is_alive() and out == [1]

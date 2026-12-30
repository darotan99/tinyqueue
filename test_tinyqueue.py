import time

import pytest

from tinyqueue import Queue, Worker


@pytest.fixture
def queue(tmp_path):
    return Queue(str(tmp_path / "q.db"))


def test_runs_task(queue):
    seen = []

    @queue.task
    def add(a, b=0):
        seen.append(a + b)

    job_id = add.delay(1, b=2)
    Worker(queue).run(burst=True)
    assert seen == [3]
    assert queue.get(job_id).status == "done"


def test_retries_then_fails(queue):
    @queue.task(max_attempts=2)
    def boom():
        raise RuntimeError("nope")

    job_id = boom.delay()
    Worker(queue, backoff=lambda _: 0).run(burst=True)
    job = queue.get(job_id)
    assert (job.status, job.attempts) == ("failed", 2)
    assert "nope" in job.last_error
    assert queue.retry_failed() == 1
    assert queue.stats()["pending"] == 1


def test_delay_and_priority(queue):
    queue.enqueue("later", delay=60)
    queue.enqueue("low")
    queue.enqueue("high", priority=5)
    assert [queue.claim().task, queue.claim().task] == ["high", "low"]
    assert queue.claim() is None


def test_expired_lease_is_reclaimed_and_stale_worker_rejected(queue):
    queue.enqueue("t")
    first = queue.claim(lease=0.01)
    time.sleep(0.05)
    second = queue.claim()
    assert second.id == first.id
    assert not queue.complete(first)
    assert queue.complete(second)


def test_expired_lease_with_no_attempts_left_fails(queue):
    job_id = queue.enqueue("t", max_attempts=1)
    queue.claim(lease=0.01)
    time.sleep(0.05)
    assert queue.claim() is None
    assert queue.get(job_id).status == "failed"


def test_heartbeat_keeps_long_job_claimed(queue):
    stolen = []

    @queue.task
    def slow():
        time.sleep(0.6)
        stolen.append(queue.claim())

    job_id = slow.delay()
    Worker(queue, lease=0.3).run_once()
    assert stolen == [None]
    assert queue.get(job_id).status == "done"


def test_purge_and_validation(queue):
    queue.enqueue("t")
    queue.complete(queue.claim())
    assert queue.purge(older_than=0) == 1
    with pytest.raises(TypeError):
        queue.enqueue("t", [object()])
    with pytest.raises(ValueError):
        queue.enqueue("t", max_attempts=0)

# tinyqueue

Background jobs for small teams. Jobs live in a SQLite file, so there is no
message broker to install or operate. No runtime dependencies.

## Install

From a clone of this repository:

```bash
pip install .
```

## Quick start

```python
# tasks.py
from tinyqueue import Queue

queue = Queue("jobs.db")

@queue.task(max_attempts=5)
def send_email(to, subject):
    ...
```

```python
# anywhere in your app
from tasks import send_email
send_email.delay("ada@example.com", subject="Welcome")
```

```bash
tinyqueue worker tasks:queue
```

For scheduling and priority, use `enqueue`:

```python
queue.enqueue("send_email", ["ada@example.com", "Reminder"],
              delay=3600, priority=10, max_attempts=5)
```

## Commands

| Command | Does |
| --- | --- |
| `tinyqueue worker tasks:queue` | Process jobs (`--burst` exits when idle) |
| `tinyqueue stats tasks:queue` | Count jobs by status |
| `tinyqueue retry tasks:queue` | Requeue failed jobs |
| `tinyqueue purge tasks:queue` | Delete done jobs older than 7 days |

Run several worker processes to process jobs in parallel.

## Guarantees and limits

- **At-least-once delivery.** If a worker dies, its job runs again after the
  lease expires (60s by default). Make tasks idempotent.
- **Retries** use exponential backoff (2s, 4s, 8s, up to 1 hour).
- **One machine.** Producers and workers must share a local disk. Do not put
  the database on a network filesystem.
- **Modest throughput.** SQLite allows one writer at a time.
- Arguments must be JSON serialisable.
- There is no per-job timeout: a hung task holds its worker.
- Put `jobs.db` on persistent storage, not a container's temporary filesystem.

If you need workers on several hosts or very high volume, use a
server-backed queue instead.

## Development

```bash
pip install -e ".[dev]"
pytest
ruff check .
```

## License

MIT

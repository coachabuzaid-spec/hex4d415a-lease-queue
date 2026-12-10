# HEX4D415A Lease Queue

A dependency-free SQLite task queue extracted and adapted from the HEX4D415A local media worker. Durable task records, explicit task-kind allowlists, transactional claims, lease expiry, stale-token rejection and bounded retries.

## Usage (Python 3.12+)

Clone or download the release source. From the repository directory:

```python
from lease_queue import Queue

queue = Queue("example.sqlite3", kinds=["demo"], lease_seconds=180)
task_id = queue.enqueue("demo", {"value": 1})
task = queue.claim()
if task is not None:
    # Execute your own explicitly authorized task handler here.
    print(queue.finish(task, result={"ok": True}))
```

Run tests: `python -m unittest -v`.

## Scope

No subprocess execution, shell commands, network calls, model access, GPU scheduling, media files or production configuration. A worker implements its own handlers and authorization. SQLite database must be on a trusted local filesystem. At-least-once processing: external side effects require idempotency. Claims have fixed leases; no heartbeat or distributed coordination. Clock changes may affect expiry; use a consistent trusted wall clock. Recovery occurs when claim is called. No automatic pruning, encryption, authentication, queue size limit or migration support. Do not expose the database or claim tokens to untrusted users. JSON input and result limit: 65,536 serialized characters.

## License

Apache-2.0. See LICENSE and NOTICE.

## Commercial roadmap

Local AI Orchestrator: planned USD 199 per workstation, perpetual license for a specified major version. The full commercial product is not released or available for purchase. This module is free.
## 0.2.0-beta.1
Queue.renew(task) extends a live claim atomically without changing its attempt count. An expired, superseded or out-of-scope claim cannot be renewed. Hosts must arrange periodic heartbeats and idempotent handlers; this is not exactly-once execution or a protection against clock jumps. Stable v0.1.0 unchanged.

## 0.2.0-beta.2
Scope completion and expired-lease recovery to configured task kinds. This is application-level scope checking, not authentication or isolation from users with database access. Regression tested with disjoint worker kinds.

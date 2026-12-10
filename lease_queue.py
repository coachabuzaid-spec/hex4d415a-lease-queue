"""Isolated durable queue adapted from the local worker. No task execution."""
import contextlib
import json
import math
import sqlite3
import time
import uuid

SCHEMA = """CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY,kind TEXT,payload TEXT,state TEXT,attempt INTEGER DEFAULT 0,max_attempts INTEGER DEFAULT 2,lease_until REAL DEFAULT 0,token TEXT,result TEXT,error TEXT,created REAL)"""

def encode(value):
    try:
        data=json.dumps(value,allow_nan=False,ensure_ascii=True,separators=(",",":"))
    except (TypeError,ValueError,RecursionError) as exc:
        raise ValueError("expected JSON-compatible data") from exc
    if len(data)>65536:
        raise ValueError("JSON payload too large")
    return data

class Queue:
    def __init__(self, path, kinds, lease_seconds=180, max_attempts=2, clock=time.time):
        if not isinstance(kinds,(set,frozenset,list,tuple)) or not kinds or any(not isinstance(k,str) or not 1<=len(k)<=100 for k in kinds):
            raise ValueError("explicit nonempty task kinds required")
        if type(lease_seconds) not in (int,float) or not 0<lease_seconds<=86400:
            raise ValueError("invalid lease duration")
        if type(max_attempts) is not int or not 1<=max_attempts<=100:
            raise ValueError("invalid retry limit")
        self.path=str(path)
        if self.path==":memory:":
            raise ValueError("a durable database path is required")
        self.kinds=frozenset(kinds)
        self.lease=float(lease_seconds)
        self.max_attempts=max_attempts
        self.clock=clock
        with self.db() as c:
            c.execute("PRAGMA journal_mode=WAL")
            c.execute(SCHEMA)

    def now(self):
        t=self.clock()
        if type(t) not in (int,float) or not 0<=t<=1e12 or not math.isfinite(t):
            raise ValueError("invalid clock")
        return float(t)

    @contextlib.contextmanager
    def db(self):
        c=sqlite3.connect(self.path,timeout=15)
        c.row_factory=sqlite3.Row
        try:
            with c:
                yield c
        finally:
            c.close()

    def enqueue(self,kind,payload):
        if not isinstance(kind,str) or kind not in self.kinds:
            raise ValueError("unsupported task")
        data=encode(payload)
        key=str(uuid.uuid4())
        with self.db() as c:
            c.execute("INSERT INTO tasks(id,kind,payload,state,created,max_attempts) VALUES(?,?,?,'queued',?,?)",(key,kind,data,self.now(),self.max_attempts))
        return key

    def claim(self):
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            now=self.now()
            marks=",".join("?" for _ in self.kinds)
            c.execute("UPDATE tasks SET state=CASE WHEN attempt>=max_attempts THEN 'failed' ELSE 'queued' END,error='expired worker lease',token=NULL,lease_until=0 WHERE state='running' AND lease_until<=? AND kind IN ("+marks+")",(now,*self.kinds))
            # Do not claim tasks outside the configured allowlist.
            marks=",".join("?" for _ in self.kinds)
            row=c.execute("SELECT * FROM tasks WHERE state='queued' AND kind IN ("+marks+") ORDER BY created,rowid LIMIT 1",tuple(self.kinds)).fetchone()
            if not row:
                return None
            token=str(uuid.uuid4())
            deadline=now+self.lease
            c.execute("UPDATE tasks SET state='running',attempt=attempt+1,lease_until=?,token=?,error=NULL WHERE id=?",(deadline,token,row["id"]))
            return {"id":row["id"],"kind":row["kind"],"payload":json.loads(row["payload"]),"token":token,"attempt":row["attempt"]+1,"lease_until":deadline}

    def finish(self,task,result=None,error=None):
        if not isinstance(task,dict) or not isinstance(task.get("id"),str) or not isinstance(task.get("token"),str):
            raise ValueError("claim id and token required")
        if error is not None and (not isinstance(error,str) or len(error)>4096):
            raise ValueError("expected bounded error string")
        data=encode(result) if error is None else None
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            now=self.now()
            row=c.execute("SELECT attempt,max_attempts,kind FROM tasks WHERE id=? AND token=? AND state='running' AND lease_until>?",(task["id"],task["token"],now)).fetchone()
            if not row or row["kind"] not in self.kinds:
                return {"id":task["id"],"state":"lease_lost"}
            state="done" if error is None else ("queued" if row["attempt"]<row["max_attempts"] else "failed")
            c.execute("UPDATE tasks SET state=?,result=?,error=?,token=NULL,lease_until=0 WHERE id=?",(state,data,error,task["id"]))
            return {"id":task["id"],"state":state}

    def renew(self,task):
        """Extend a live claim; expired or superseded claims cannot be revived."""
        if not isinstance(task,dict) or not isinstance(task.get("id"),str) or not isinstance(task.get("token"),str):
            raise ValueError("claim id and token required")
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            now=self.now()
            row=c.execute("SELECT lease_until,kind FROM tasks WHERE id=? AND token=? AND state='running' AND lease_until>?",(task["id"],task["token"],now)).fetchone()
            if not row or row["kind"] not in self.kinds:
                return {"id":task["id"],"state":"lease_lost"}
            deadline=max(row["lease_until"],now+self.lease)
            c.execute("UPDATE tasks SET lease_until=? WHERE id=? AND token=?",(deadline,task["id"],task["token"]))
            return {"id":task["id"],"state":"running","lease_until":deadline}

    def status(self,limit=25):
        if type(limit) is not int or not 1<=limit<=1000:
            raise ValueError("invalid limit")
        with self.db() as c:
            return [dict(r) for r in c.execute("SELECT id,kind,state,attempt,result,error FROM tasks ORDER BY created DESC,rowid DESC LIMIT ?",(limit,))]
import pathlib
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from lease_queue import Queue

class QueueTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=pathlib.Path(self.tmp.name)/"queue.sqlite3"
        self.t=100
        self.q=Queue(self.path,["demo"],lease_seconds=10,clock=lambda:self.t)
    def test_empty(self): self.assertIsNone(self.q.claim())
    def test_roundtrip(self):
        key=self.q.enqueue("demo",{"value":1})
        task=self.q.claim()
        self.assertEqual((key,{"value":1},1),(task["id"],task["payload"],task["attempt"]))
        self.assertEqual(self.q.finish(task,{"ok":True})["state"],"done")
        self.assertEqual(self.q.status()[0]["state"],"done")
    def test_allowlist(self):
        with self.assertRaises(ValueError): self.q.enqueue("other",{})
    def test_other_worker_kind(self):
        self.q.enqueue("demo",{})
        other=Queue(self.path,["other"],clock=lambda:self.t)
        self.assertIsNone(other.claim())
    def test_persistence(self):
        key=self.q.enqueue("demo",{})
        other=Queue(self.path,["demo"],clock=lambda:self.t)
        self.assertEqual(other.claim()["id"],key)
    def test_expired_before_reclaim(self):
        self.q.enqueue("demo",{})
        task=self.q.claim()
        self.t=110
        self.assertEqual(self.q.finish(task)["state"],"lease_lost")
        self.assertEqual(self.q.claim()["attempt"],2)
    def test_stale_token(self):
        self.q.enqueue("demo",{})
        old=self.q.claim()
        self.t=111
        new=self.q.claim()
        self.assertEqual(self.q.finish(old)["state"],"lease_lost")
        self.assertEqual(self.q.finish(new)["state"],"done")
    def test_retry_limit(self):
        self.q.enqueue("demo",{})
        task=self.q.claim()
        task["attempt"]=999
        self.assertEqual(self.q.finish(task,error="retry")["state"],"queued")
        task=self.q.claim()
        task["attempt"]=0
        self.assertEqual(self.q.finish(task,error="fail")["state"],"failed")
    def test_expiration_limit(self):
        self.q.enqueue("demo",{})
        self.q.claim()
        self.t=111
        self.q.claim()
        self.t=122
        self.assertIsNone(self.q.claim())
        self.assertEqual(self.q.status()[0]["state"],"failed")
    def test_duplicate_finish(self):
        self.q.enqueue("demo",{})
        task=self.q.claim()
        self.q.finish(task)
        self.assertEqual(self.q.finish(task)["state"],"lease_lost")
    def test_concurrent_claim(self):
        key=self.q.enqueue("demo",{})
        with ThreadPoolExecutor(max_workers=4) as pool:
            claims=list(pool.map(lambda _:self.q.claim(),range(4)))
        actual=[c for c in claims if c is not None]
        self.assertEqual(len(actual),1)
        self.assertEqual(actual[0]["id"],key)
    def test_payload_bounds(self):
        for p in ({"x":float("nan")},{"x":"x"*65536},{1,2}):
            with self.assertRaises(ValueError): self.q.enqueue("demo",p)
    def test_bad_settings(self):
        for n in (0,True,101):
            with self.assertRaises(ValueError): Queue(self.path,["demo"],max_attempts=n)
    def test_bad_claim(self):
        with self.assertRaises(ValueError): self.q.finish({})
    def test_fifo(self):
        first=self.q.enqueue("demo",{})
        self.q.enqueue("demo",{})
        self.assertEqual(self.q.claim()["id"],first)
if __name__=="__main__": unittest.main()
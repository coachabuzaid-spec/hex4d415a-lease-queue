import unittest,tempfile,pathlib
from lease_queue import Queue
class ScopeTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup)
        self.t=100
        p=pathlib.Path(d.name)/"q.sqlite3"
        self.a=Queue(p,["render"],lease_seconds=10,clock=lambda:self.t)
        self.b=Queue(p,["voice"],lease_seconds=10,clock=lambda:self.t)
    def test_finish_scope(self):
        self.a.enqueue("render",{});t=self.a.claim()
        self.assertEqual(self.b.finish(t)["state"],"lease_lost")
        self.assertEqual(self.a.finish(t)["state"],"done")
    def test_error_scope(self):
        self.a.enqueue("render",{});t=self.a.claim()
        self.assertEqual(self.b.finish(t,error="fake")["state"],"lease_lost")
        self.assertEqual(self.a.finish(t)["state"],"done")
    def test_expiry_scope(self):
        self.a.enqueue("render",{});self.a.claim();self.t=111
        self.assertIsNone(self.b.claim())
        self.assertEqual(self.a.status()[0]["state"],"running")
        self.assertEqual(self.a.claim()["attempt"],2)
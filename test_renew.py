import unittest,tempfile,pathlib
from lease_queue import Queue
class RenewalTests(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup)
        self.path=pathlib.Path(d.name)/"q.sqlite3";self.t=100
        self.q=Queue(self.path,["render"],lease_seconds=10,clock=lambda:self.t)
    def claim(self):self.q.enqueue("render",{});return self.q.claim()
    def test_renew_and_finish(self):
        task=self.claim();self.t=108
        self.assertEqual(self.q.renew(task)["lease_until"],118)
        self.t=111;self.assertIsNone(self.q.claim());self.assertEqual(self.q.finish(task)["state"],"done")
    def test_expired(self):
        task=self.claim();self.t=110
        self.assertEqual(self.q.renew(task)["state"],"lease_lost")
        new=self.q.claim();self.assertEqual(new["attempt"],2)
        self.assertEqual(self.q.renew(task)["state"],"lease_lost")
    def test_other_kind(self):
        task=self.claim();other=Queue(self.path,["voice"],clock=lambda:self.t)
        self.assertEqual(other.renew(task)["state"],"lease_lost")
    def test_no_shortening(self):
        task=self.claim();self.t=101
        other=Queue(self.path,["render"],lease_seconds=1,clock=lambda:self.t)
        self.assertEqual(other.renew(task)["lease_until"],110)
    def test_invalid(self):
        with self.assertRaises(ValueError):self.q.renew({})
if __name__=="__main__":unittest.main()
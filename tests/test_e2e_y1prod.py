"""End-to-end tests against a real y1prod producer (mutual TLS + OAuth 2.0).

Skipped unless y1prod is importable:  pip install --no-deps git+https://github.com/openwiran/y1prod
(the producer itself needs only the standard library; uric is only needed by the xApp).
Measurements are fed through the producer's ingest endpoint, as the y1-rai-collector xApp would do.
"""

import asyncio
import json
import logging
import os
import queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

try:
    from y1prod import pki
    from y1prod.producer import config as y1config
    from y1prod.producer.app import Producer
except ImportError:  # pragma: no cover
    pki = None

from y1consumer import NotificationServer, Y1Client, Y1Error, rai

INGEST_TOKEN = "test-ingest"
UE1 = rai.parse_target("1@00101/010040")
UE2 = rai.parse_target("2@00101/010040#1")


@unittest.skipIf(pki is None, "y1prod is not installed")
class AgainstY1Prod(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        logging.getLogger("y1prod.security").setLevel(logging.CRITICAL)   # the error tests trigger them
        cls.pki = tempfile.mkdtemp(prefix="y1consumer-pki-")
        pki.create(cls.pki, ["consumer-1", "consumer-2"], [])
        p = lambda n: os.path.join(cls.pki, n)  # noqa: E731
        cfg = y1config.load(None, {
            "y1": {"host": "127.0.0.1", "port": 0,
                   "tls": {"enabled": True, "cert": p("producer.crt"), "key": p("producer.key"), "ca": p("ca.crt")}},
            "notifications": {"tls": {"cert": p("producer.crt"), "key": p("producer.key"), "ca": p("ca.crt")}},
            "management": {"host": "127.0.0.1", "port": 0, "ingest_token": INGEST_TOKEN},
            "consumers": [
                {"client_id": "consumer-1", "client_secret": "s1", "cert_cn": "consumer-1"},
                {"client_id": "consumer-2", "client_secret": "s2", "cert_cn": "consumer-2",
                 "scopes": ["Y1_RAI_Query"]},
            ],
            "limits": {"min_notification_period_ms": 100, "rate_per_s": 1000, "burst": 1000},
            "log_level": "ERROR",
        })
        cls.loop = asyncio.new_event_loop()
        ready = threading.Event()

        def run():
            asyncio.set_event_loop(cls.loop)

            async def start():
                cls.producer = Producer(cfg)
                await cls.producer.start()
                ready.set()
            cls.loop.run_until_complete(start())
            cls.loop.run_forever()
        cls.thread = threading.Thread(target=run, daemon=True)
        cls.thread.start()
        assert ready.wait(10), "producer did not start"
        cls.api_root = cls.producer.api_root
        cls.mgmt = f"http://127.0.0.1:{cls.producer.mgmt_server.port}"
        cls.stop_feed = threading.Event()
        cls.feeder = threading.Thread(target=cls.feed, daemon=True)
        cls.feed_once(history=10)
        cls.feeder.start()

    @classmethod
    def tearDownClass(cls):
        cls.stop_feed.set()
        asyncio.run_coroutine_threadsafe(cls.producer.stop(), cls.loop).result(10)
        cls.loop.call_soon_threadsafe(cls.loop.stop)
        cls.thread.join(5)
        cls.loop.close()

    # -------------------------------------------------------------- helpers

    @classmethod
    def mgmt_call(cls, method, path, body=None, headers=None):
        req = urllib.request.Request(cls.mgmt + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Content-Type": "application/json", **(headers or {})})
        with urllib.request.urlopen(req, timeout=5) as r:
            data = r.read()
            return json.loads(data) if data else None

    @classmethod
    def feed_once(cls, history=1):
        now = time.time()
        samples = [{"targetEntity": t, "node": "gnb_test", "t": now - (history - 1 - i), "gp_ms": 1000,
                    "thp_dl_bps": 2e6 + 1e4 * i, "thp_ul_bps": 5e5, "delay_dl_ms": 6.0, "loss_dl": 0.01}
                   for t in (UE1, UE2) for i in range(history)]
        cls.mgmt_call("POST", "/ingest/v1/samples", {"source": "test", "samples": samples},
                      {"Authorization": f"Bearer {INGEST_TOKEN}"})

    @classmethod
    def feed(cls):
        while not cls.stop_feed.wait(1):
            try:
                cls.feed_once()
            except OSError:
                pass

    def client(self, cid="consumer-1", secret="s1"):
        p = lambda n: os.path.join(self.pki, n)  # noqa: E731
        return Y1Client(self.api_root, ca=p("ca.crt"), cert=p(f"{cid}.crt"), key=p(f"{cid}.key"),
                        client_id=cid, client_secret=secret)

    def server(self, inbox):
        p = lambda n: os.path.join(self.pki, n)  # noqa: E731
        return NotificationServer(inbox.put, "127.0.0.1", 0, cert=p("consumer-1.crt"),
                                  key=p("consumer-1.key"), ca=p("ca.crt")).start()

    # -------------------------------------------------------------- tests

    def test_subscribe_update_unsubscribe(self):
        inbox = queue.Queue()
        srv = self.server(inbox)
        c = self.client()
        try:
            body = rai.subscription([UE1, UE2], srv.url(), 300,
                                    [rai.validity_period(-1000, 1000), rai.validity_period(1000, 1000)])
            sid, rep = c.subscribe(body)
            self.assertTrue(sid)
            self.assertEqual(rep["raiType"], rai.RAI_TYPE)
            n = inbox.get(timeout=5)
            self.assertEqual(n["subscriptionId"], sid)
            reports = n["raiReports"]
            self.assertEqual({rai.target_label(r["targetEntity"]) for r in reports},
                             {"1@00101/010040", "2@00101/010040#1"})
            self.assertTrue(any("confidence" in r for r in reports), "prediction expected")
            self.assertTrue(any("confidence" not in r for r in reports), "statistics expected")
            self.assertIn("avgRlcThroughputDl", reports[0]["raiContents"])

            body["filterParameters"] = rai.filter_parameters(["AVG_PACKET_DELAY_DL"])
            c.update(sid, body)
            deadline = time.time() + 5
            while time.time() < deadline:
                n = inbox.get(timeout=5)
                if all(set(r["raiContents"]) <= {"avgPacketDelayDl"} for r in n["raiReports"]):
                    break
            else:
                self.fail("update not applied")

            c.unsubscribe(sid)
            with self.assertRaises(Y1Error) as ctx:
                c.unsubscribe(sid)
            self.assertEqual(ctx.exception.status, 404)
        finally:
            srv.stop()

    def test_termination_notification(self):
        inbox = queue.Queue()
        srv = self.server(inbox)
        try:
            sid, _ = self.client().subscribe(rai.subscription([UE1], srv.url(), 5000))
            self.mgmt_call("DELETE", f"/api/subscriptions/{sid}?cause=OVERLOAD")
            while True:
                n = inbox.get(timeout=5)
                if n.get("terminationIndication"):
                    break
            self.assertEqual(n["terminationCause"], "OVERLOAD")
        finally:
            srv.stop()

    def test_query(self):
        res = self.client("consumer-2", "s2").query(rai.RAI_TYPE, rai.RAI_TYPE_VERSION, [UE1],
                                                    filter_parameters=rai.filter_parameters(["AVG_PACKET_DELAY_DL"]))
        self.assertEqual(len(res["raiReports"]), 1)
        self.assertEqual(res["raiReports"][0]["raiContents"], {"avgPacketDelayDl": 6})

    def test_errors(self):
        with self.assertRaises(Y1Error) as ctx:
            self.client("consumer-1", "wrong").query(rai.RAI_TYPE, rai.RAI_TYPE_VERSION, [UE1])
        self.assertEqual(ctx.exception.status, 401)
        with self.assertRaises(Y1Error) as ctx:   # consumer-2 only has the Y1_RAI_Query scope
            self.client("consumer-2", "s2").subscribe(rai.subscription([UE1], "https://localhost:1/n"))
        self.assertIn(ctx.exception.status, (401, 403))
        with self.assertRaises(Y1Error) as ctx:   # no measurements for this UE
            self.client().query(rai.RAI_TYPE, rai.RAI_TYPE_VERSION, [rai.parse_target("99@00101/010040")])
        self.assertEqual(ctx.exception.problem.get("cause"), "DATA_UNAVAILABLE")

    def test_cli(self):
        common = ["--api-root", self.api_root, "--pki", self.pki, "--target", "1@00101/010040"]
        out = subprocess.run([sys.executable, "-m", "y1consumer", "query", *common,
                              "--client-id", "consumer-2", "--client-secret", "s2"],
                             capture_output=True, text=True, timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("[query] 1@00101/010040", out.stdout)
        out = subprocess.run([sys.executable, "-m", "y1consumer", "subscribe", *common,
                              "--client-id", "consumer-1", "--client-secret", "s1", "--listen", "127.0.0.1:0",
                              "--period-ms", "300", "--validity=-1000:1000", "--duration", "2"],
                             capture_output=True, text=True, timeout=30)
        self.assertEqual(out.returncode, 0, out.stderr)
        self.assertIn("[#1] 1@00101/010040", out.stdout)
        self.assertIn("deleted", out.stderr)


if __name__ == "__main__":
    unittest.main()

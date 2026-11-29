"""Unit tests: request builders and the notification server (plain HTTP, no producer needed)."""

import http.client
import json
import queue
import unittest

from y1consumer import NotificationServer, rai


class RaiBuilders(unittest.TestCase):
    def test_parse_target_roundtrip(self):
        for text in ("1@00101/010040", "7@001001/0a0b0c#1", "2@00101/010040#1-000001"):
            self.assertEqual(rai.target_label(rai.parse_target(text)), text.lower())
        t = rai.parse_target("2@00101/010040#1-ABCDEF")
        self.assertEqual(t, {"ueId": {"amfUeNgapId": 2, "guami": {"plmnId": {"mcc": "001", "mnc": "01"},
                                                                   "amfId": "010040"}},
                             "snssai": {"sst": 1, "sd": "abcdef"}})

    def test_parse_target_rejects_garbage(self):
        for bad in ("", "x@00101/010040", "1@001/010040", "1@00101/01004"):
            with self.assertRaises(ValueError):
                rai.parse_target(bad)

    def test_subscription(self):
        ue = rai.target_entity(1, "001", "01", "010040")
        sub = rai.subscription([ue], "https://c:9443/n", 1000, [rai.validity_period(-1000, 1000)],
                               rai.filter_parameters(["AVG_PACKET_DELAY_DL"], [0, 5, 10]))
        self.assertEqual(sub["raiType"], "RAN performance analytics")
        self.assertEqual(sub["notificationCriteria"], {"notificationMethod": "PERIODIC", "notificationPeriod": 1000})
        self.assertEqual(sub["expectedValidityPeriodsRelative"], [{"startTimeRelative": -1000, "durationMilliSecond": 1000}])
        self.assertEqual(sub["filterParameters"]["binRangeList"],
                         [{"startValue": 0, "endValue": 5}, {"startValue": 5, "endValue": 10}])

    def test_unknown_filter(self):
        with self.assertRaises(ValueError):
            rai.filter_parameters(["AVG_FOO"])

    def test_format_time(self):
        self.assertEqual(rai.format_time(0), "1970-01-01T00:00:00.000Z")

    def test_format_report(self):
        line = rai.format_report({"targetEntity": rai.parse_target("1@00101/010040"),
                                  "validityPeriod": {"startTime": "T", "durationMilliSecond": 1000},
                                  "raiContents": {"avgPacketDelayDl": 6, "avgPacketLossRateDl": 15},
                                  "confidence": 40})
        self.assertIn("delayDL=6ms", line)
        self.assertIn("lossDL=1.5%", line)
        self.assertIn("conf=40%", line)


class NotificationServerPlain(unittest.TestCase):
    def setUp(self):
        self.inbox = queue.Queue()
        self.server = NotificationServer(self.inbox.put, "127.0.0.1", 0).start()

    def tearDown(self):
        self.server.stop()

    def post(self, body, path="/y1/notifications", ctype="application/json"):
        c = http.client.HTTPConnection("127.0.0.1", self.server.port, timeout=5)
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        c.request("POST", path, data, {"Content-Type": ctype})
        r = c.getresponse()
        out = r.status, r.read()
        c.close()
        return out

    def test_valid_notification(self):
        n = {"subscriptionId": "abc", "raiReports": [{"targetEntity": {}, "raiContents": {}}]}
        self.assertEqual(self.post(n)[0], 204)
        self.assertEqual(self.inbox.get_nowait(), n)

    def test_termination(self):
        n = {"subscriptionId": "abc", "terminationIndication": True, "terminationCause": "OVERLOAD"}
        self.assertEqual(self.post(n)[0], 204)

    def test_errors(self):
        status, body = self.post({"subscriptionId": "abc"})
        self.assertEqual(status, 400)
        self.assertEqual(json.loads(body)["cause"], "INVALID_MSG_FORMAT")
        self.assertEqual(self.post(b"{", )[0], 400)
        self.assertEqual(self.post({"subscriptionId": "a", "terminationIndication": True}, path="/x")[0], 404)
        self.assertEqual(self.post(b"x", ctype="text/plain")[0], 415)
        self.assertTrue(self.inbox.empty())

    def test_url(self):
        self.assertEqual(self.server.url(), f"http://localhost:{self.server.port}/y1/notifications")


if __name__ == "__main__":
    unittest.main()

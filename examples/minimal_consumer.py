"""The smallest useful Y1 consumer: subscribe, print a few notifications, run one query, unsubscribe.

The defaults match a standard y1prod deployment (y1prod README quick start): producer on
https://localhost:8443, certificates from `y1-pki --out pki --consumer consumer-1` in ./pki, client
consumer-1 from examples/producer.json, notifications on 127.0.0.1:9443, and a UE of the uric simulator
(`uric-sim --churn 0`). From the y1prod checkout:

    python /path/to/y1consumer/examples/minimal_consumer.py
    python /path/to/y1consumer/examples/minimal_consumer.py --target 2@00101/010040#1 --count 10
"""

import argparse
import os
import queue

from y1consumer import NotificationServer, Y1Client, rai

ap = argparse.ArgumentParser(description="Minimal Y1 consumer")
ap.add_argument("--api-root", default="https://localhost:8443", help="{apiRoot} of the Y1 producer")
ap.add_argument("--pki", default="pki", help="directory with ca.crt and <client-id>.crt/.key")
ap.add_argument("--client-id", default="consumer-1", help="OAuth 2.0 client_id")
ap.add_argument("--client-secret", default="consumer-1-secret", help="OAuth 2.0 client secret")
ap.add_argument("--listen", default="127.0.0.1:9443", help="notification server address host:port")
ap.add_argument("--target", action="append", metavar="UE",
                help="AMF_UE_NGAP_ID@MCCMNC/AMFID[#SST[-SD]], repeatable (default 1@00101/010040)")
ap.add_argument("--period-ms", type=int, default=1000, help="notificationPeriod in ms")
ap.add_argument("--count", type=int, default=5, help="notifications to print before the query")
args = ap.parse_args()

ca = os.path.join(args.pki, "ca.crt")
cert = os.path.join(args.pki, f"{args.client_id}.crt")
key = os.path.join(args.pki, f"{args.client_id}.key")
host, _, port = args.listen.rpartition(":")

# 1. A client for the producer's Y1 APIs: mutual TLS + OAuth 2.0 client credentials.
client = Y1Client(args.api_root, ca=ca, cert=cert, key=key,
                  client_id=args.client_id, client_secret=args.client_secret)

# 2. A server for RAI_Notify. The producer must present a certificate signed by our CA.
inbox: "queue.Queue[dict]" = queue.Queue()
server = NotificationServer(inbox.put, host, int(port), cert=cert, key=key, ca=ca).start()

# 3. What we want to know: the target UEs, every period, with the statistics of the last
#    period and a prediction for the next one.
targets = [rai.parse_target(t) for t in args.target or ["1@00101/010040"]]
p = args.period_ms
sub_id, _ = client.subscribe(rai.subscription(
    targets, server.url(), period_ms=p,
    validity_periods=[rai.validity_period(-p, p), rai.validity_period(p, p)]))

try:
    for _ in range(args.count):
        notification = inbox.get(timeout=10)
        if notification.get("terminationIndication"):
            print("terminated:", notification.get("terminationCause"))
            sub_id = None
            break
        for report in notification["raiReports"]:
            print(rai.format_report(report))

    # 4. A one-shot query does not need a subscription.
    result = client.query(rai.RAI_TYPE, rai.RAI_TYPE_VERSION, targets)
    for report in result["raiReports"]:
        print("[query]", rai.format_report(report))
finally:
    if sub_id:
        client.unsubscribe(sub_id)
    server.stop()

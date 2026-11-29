"""Command line Y1 consumer.

The defaults match a standard y1prod deployment (y1prod README quick start): producer on
https://localhost:8443, certificates from `y1-pki --out pki` in ./pki, client consumer-1 from
examples/producer.json, notifications on 127.0.0.1:9443 and UE 1@00101/010040 of the uric simulator.
From the y1prod checkout:

    y1consumer subscribe
    y1consumer subscribe --target 1@00101/010040 --target 2@00101/010040#1 --period-ms 1000
    y1consumer query --client-id consumer-2 --client-secret consumer-2-secret

`subscribe` creates a periodic RAI subscription, prints every notification until Ctrl-C (or --duration),
then deletes the subscription. `query` runs one RAI_Query and prints the result.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading

from . import rai
from .client import Y1Client, Y1Error
from .notifications import NotificationServer

log = logging.getLogger("y1consumer")

DEFAULT_TARGET = "1@00101/010040"


def build_parser() -> argparse.ArgumentParser:
    common = argparse.ArgumentParser(add_help=False)
    g = common.add_argument_group("producer and credentials")
    g.add_argument("--api-root", default="https://localhost:8443", help="{apiRoot} of the Y1 producer")
    g.add_argument("--pki", default="pki", help="directory with ca.crt and <client-id>.crt/.key (as created by y1-pki)")
    g.add_argument("--ca", help="CA certificate (default <pki>/ca.crt)")
    g.add_argument("--cert", help="consumer certificate (default <pki>/<client-id>.crt)")
    g.add_argument("--key", help="consumer private key (default <pki>/<client-id>.key)")
    g.add_argument("--client-id", default="consumer-1", help="OAuth 2.0 client_id")
    g.add_argument("--client-secret", default="consumer-1-secret", help="OAuth 2.0 client secret")
    r = common.add_argument_group("analytics request")
    r.add_argument("--target", action="append", metavar="UE",
                   help=f"target entity AMF_UE_NGAP_ID@MCCMNC/AMFID[#SST[-SD]], repeatable "
                        f"(default {DEFAULT_TARGET})")
    r.add_argument("--filters", help="analyticsSubsetFilters, e.g. AVG_RLC_THROUGHPUT_DL,AVG_PACKET_DELAY_DL")
    r.add_argument("--bins", help="binRangeList edges in ms for the delay distribution, e.g. 0,2,5,10,20")
    r.add_argument("--json", action="store_true", help="print the raw JSON instead of one line per report")
    common.add_argument("--log-level", default="INFO")

    ap = argparse.ArgumentParser(prog="y1consumer", description="Example O-RAN Y1 consumer",
                                 formatter_class=argparse.RawDescriptionHelpFormatter,
                                 epilog=__doc__.split("\n\n", 1)[1])
    sub = ap.add_subparsers(dest="command", required=True)

    s = sub.add_parser("subscribe", parents=[common], help="subscribe and print RAI notifications")
    s.add_argument("--listen", default="127.0.0.1:9443", help="notification server address host:port")
    s.add_argument("--notify-url", help="notificationTargetAddress (default derived from --listen)")
    s.add_argument("--period-ms", type=int, default=2000, help="notificationPeriod in ms")
    s.add_argument("--validity", action="append", metavar="START_MS[:DURATION_MS]",
                   help="expectedValidityPeriodsRelative, repeatable: -2000:2000 = last 2 s, 1000:2000 = "
                        "prediction (default: both, scaled to --period-ms)")
    s.add_argument("--duration", type=float, default=0, help="stop after N seconds (default: until Ctrl-C)")

    q = sub.add_parser("query", parents=[common], help="run one RAI_Query")
    q.add_argument("--window", metavar="START_ISO:DURATION_MS",
                   help="absolute expectedValidityPeriod (default: the producer's recent window)")
    return ap


def make_client(a: argparse.Namespace) -> Y1Client:
    a.ca = a.ca or os.path.join(a.pki, "ca.crt")
    a.cert = a.cert or os.path.join(a.pki, f"{a.client_id}.crt")
    a.key = a.key or os.path.join(a.pki, f"{a.client_id}.key")
    return Y1Client(a.api_root, ca=a.ca, cert=a.cert, key=a.key,
                    client_id=a.client_id, client_secret=a.client_secret)


def print_reports(prefix: str, reports: list) -> None:
    for r in reports:
        print(f"{prefix} {rai.format_report(r)}", flush=True)


def cmd_query(a: argparse.Namespace, targets: list, filters) -> int:
    client = make_client(a)
    periods = None
    if a.window:
        start, _, dur = a.window.rpartition(":")
        periods = [{"startTime": start, "durationMilliSecond": int(dur)}]
    try:
        result = client.query(rai.RAI_TYPE, rai.RAI_TYPE_VERSION, targets, periods, filters)
    except (Y1Error, OSError) as exc:
        log.error("RAI_Query failed: %s", exc)
        return 1
    if a.json:
        print(json.dumps(result, indent=2))
    else:
        print_reports("[query]", result.get("raiReports", []))
    return 0


def cmd_subscribe(a: argparse.Namespace, targets: list, filters) -> int:
    client = make_client(a)
    tls = a.api_root.startswith("https:")
    stop = threading.Event()
    state = {"id": None, "count": 0}

    def on_notification(n: dict) -> None:
        if n["subscriptionId"] != state["id"]:
            log.warning("notification for an unknown subscription %s", n["subscriptionId"])
            return
        if n.get("terminationIndication"):
            log.warning("subscription %s terminated by the producer (cause %s)",
                        n["subscriptionId"], n.get("terminationCause", "-"))
            state["id"] = None
            stop.set()
            return
        state["count"] += 1
        if a.json:
            print(json.dumps(n, indent=2), flush=True)
        else:
            print_reports(f"[#{state['count']}]", n["raiReports"])

    host, _, port = a.listen.rpartition(":")
    # The producer authenticates to us with its own certificate: same CA, mutual TLS.
    server = NotificationServer(on_notification, host or "0.0.0.0", int(port),
                                cert=a.cert if tls else None, key=a.key if tls else None,
                                ca=a.ca if tls else None).start()
    notify_url = a.notify_url or server.url()
    log.info("notification server listening, target address %s", notify_url)

    periods = []
    p = a.period_ms
    for v in a.validity or [f"-{p}:{p}", f"{p}:{p}"]:   # statistics of the last period + prediction
        start, _, dur = v.partition(":")
        periods.append(rai.validity_period(int(start), int(dur) if dur else None))
    body = rai.subscription(targets, notify_url, a.period_ms, periods, filters)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        try:
            state["id"], _ = client.subscribe(body)
        except (Y1Error, OSError) as exc:
            log.error("RAI_Subscribe failed: %s", exc)
            return 1
        stop.wait(a.duration or None)
    finally:
        if state["id"]:
            try:
                client.unsubscribe(state["id"])
                log.info("subscription %s deleted", state["id"])
            except (Y1Error, OSError) as exc:
                log.warning("RAI_Unsubscribe failed: %s", exc)
        server.stop()
        log.info("%d notification(s) received", state["count"])
    return 0


def main(argv=None) -> None:
    a = build_parser().parse_args(argv)
    logging.basicConfig(level=getattr(logging, a.log_level.upper(), logging.INFO),
                        format="%(asctime)s %(levelname)-7s %(message)s")
    try:
        targets = [rai.parse_target(t) for t in a.target or [DEFAULT_TARGET]]
        filters = rai.filter_parameters(
            [f.strip() for f in (a.filters or "").split(",") if f.strip()],
            [int(x) for x in a.bins.split(",")] if a.bins else ())
    except ValueError as exc:
        sys.exit(f"y1consumer: {exc}")
    sys.exit(cmd_query(a, targets, filters) if a.command == "query" else cmd_subscribe(a, targets, filters))


if __name__ == "__main__":
    main()

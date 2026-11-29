"""Builders and formatters for the RAI type *RAN performance analytics* (ETSI TS 104 304, Y1TD).

These helpers only shape plain ``dict`` objects; the JSON that goes on the wire is exactly what you see.
"""

from __future__ import annotations

import re
import time
from datetime import datetime, timezone
from typing import Iterable, Optional

RAI_TYPE = "RAN performance analytics"
RAI_TYPE_VERSION = "1.1.0"

# analyticsSubsetFilters values and the RaiContents attribute each one selects
ATTRIBUTES = {
    "AVG_RLC_THROUGHPUT_DL": "avgRlcThroughputDl",   # BitRate string, e.g. "2.05 Mbps"
    "AVG_RLC_THROUGHPUT_UL": "avgRlcThroughputUl",
    "AVG_PACKET_DELAY_DL": "avgPacketDelayDl",       # ms
    "AVG_PACKET_DELAY_UL": "avgPacketDelayUl",
    "AVG_PACKET_LOSS_RATE_DL": "avgPacketLossRateDl",  # units of 0.1 %
    "AVG_PACKET_LOSS_RATE_UL": "avgPacketLossRateUl",
    "DIST_PACKET_DELAY_DL": "distPacketDelayDl",     # counts per binRangeList bin
    "DIST_PACKET_DELAY_UL": "distPacketDelayUl",
}


# ---------------------------------------------------------------------- target entities

def target_entity(amf_ue_ngap_id: int, mcc: str, mnc: str, amf_id: str,
                  sst: Optional[int] = None, sd: Optional[str] = None) -> dict:
    """A ``TargetEntity``: a UE (``UeId`` = AMF UE NGAP ID + GUAMI), optionally restricted to one slice."""
    entity: dict = {"ueId": {"amfUeNgapId": amf_ue_ngap_id,
                             "guami": {"plmnId": {"mcc": mcc, "mnc": mnc}, "amfId": amf_id.lower()}}}
    if sst is not None:
        entity["snssai"] = {"sst": sst, **({"sd": sd.lower()} if sd else {})}
    return entity


_UE = re.compile(r"^(\d+)@(\d{3})(\d{2,3})/([0-9A-Fa-f]{6})(?:#(\d{1,3})(?:-([0-9A-Fa-f]{6}))?)?$")


def parse_target(text: str) -> dict:
    """Parse ``AMF_UE_NGAP_ID@MCCMNC/AMFID[#SST[-SD]]``, e.g. ``1@00101/010040#1``."""
    m = _UE.match(text.strip())
    if not m:
        raise ValueError(f"bad target {text!r}: expected AMF_UE_NGAP_ID@MCCMNC/AMFID[#SST[-SD]]")
    ngap, mcc, mnc, amf, sst, sd = m.groups()
    return target_entity(int(ngap), mcc, mnc, amf, int(sst) if sst else None, sd)


def target_label(entity: dict) -> str:
    """Inverse of :func:`parse_target`."""
    ue = entity["ueId"]
    plmn = ue["guami"]["plmnId"]
    label = f"{ue['amfUeNgapId']}@{plmn['mcc']}{plmn['mnc']}/{ue['guami']['amfId']}"
    if entity.get("snssai"):
        s = entity["snssai"]
        label += f"#{s['sst']}" + (f"-{s['sd']}" if s.get("sd") else "")
    return label


# ---------------------------------------------------------------------- requests

def validity_period(start_ms: int, duration_ms: Optional[int] = None) -> dict:
    """A relative validity period: negative start = statistics of the past, positive = prediction."""
    p = {"startTimeRelative": start_ms}
    if duration_ms is not None:
        p["durationMilliSecond"] = duration_ms
    return p


def filter_parameters(attributes: Iterable[str] = (), bin_edges: Iterable[int] = ()) -> Optional[dict]:
    """``FilterParameters``: which attributes to report and the delay histogram bins (edges in ms)."""
    fp: dict = {}
    attributes = list(attributes)
    if attributes:
        unknown = [a for a in attributes if a not in ATTRIBUTES]
        if unknown:
            raise ValueError(f"unknown analyticsSubsetFilters: {', '.join(unknown)}")
        fp["analyticsSubsetFilters"] = attributes
    edges = list(bin_edges)
    if edges:
        fp["binRangeList"] = [{"startValue": a, "endValue": b} for a, b in zip(edges, edges[1:])]
    return fp or None


def subscription(targets: list, notify_url: str, period_ms: int = 2000,
                 validity_periods: Optional[list] = None, filters: Optional[dict] = None,
                 start_time: Optional[float] = None) -> dict:
    """A periodic ``RaiSubscription`` for RAN performance analytics."""
    criteria: dict = {"notificationMethod": "PERIODIC", "notificationPeriod": period_ms}
    if start_time is not None:
        criteria["notificationStartTime"] = format_time(start_time)
    sub: dict = {"raiType": RAI_TYPE, "raiTypeVersion": RAI_TYPE_VERSION, "targetEntities": targets,
                 "notificationCriteria": criteria, "notificationTargetAddress": notify_url}
    if validity_periods:
        sub["expectedValidityPeriodsRelative"] = validity_periods
    if filters:
        sub["filterParameters"] = filters
    return sub


def format_time(t: Optional[float] = None) -> str:
    """RFC 3339 ``DateTime`` in UTC with milliseconds."""
    dt = datetime.fromtimestamp(time.time() if t is None else t, timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


# ---------------------------------------------------------------------- output

_SHORT = {"avgRlcThroughputDl": "thpDL", "avgRlcThroughputUl": "thpUL",
          "avgPacketDelayDl": "delayDL", "avgPacketDelayUl": "delayUL",
          "avgPacketLossRateDl": "lossDL", "avgPacketLossRateUl": "lossUL",
          "distPacketDelayDl": "distDL", "distPacketDelayUl": "distUL"}


def format_contents(contents: dict) -> str:
    """One-line rendering of ``RaiContents`` with units."""
    out = []
    for k, v in contents.items():
        if k.startswith("avgPacketLossRate"):
            v = f"{v / 10:.1f}%"
        elif k.startswith("avgPacketDelay"):
            v = f"{v}ms"
        elif isinstance(v, list):
            v = "[" + ",".join(map(str, v)) + "]"
        out.append(f"{_SHORT.get(k, k)}={v}")
    return " ".join(out)


def format_report(report: dict) -> str:
    """One-line rendering of a ``RaiReport`` (a prediction carries ``confidence``)."""
    vp = report.get("validityPeriod", {})
    kind = f"predicted conf={report['confidence']}%" if "confidence" in report else "measured"
    return (f"{target_label(report['targetEntity']):<24} {vp.get('startTime', '?')} "
            f"+{vp.get('durationMilliSecond', 0)}ms {kind:<18} {format_contents(report.get('raiContents', {}))}")

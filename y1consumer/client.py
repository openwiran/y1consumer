"""Y1 client: OAuth 2.0 token handling plus the two Y1 service APIs of a Near-RT RIC.

* ``Y1_RAI_Subscription`` v1 — create (POST), update (PUT) and delete (DELETE) a subscription.
* ``Y1_RAI_Query`` v1 — one-shot query of RAN Analytics Information (GET).

Every request runs over mutual TLS: the client verifies the producer against the CA and presents its own
certificate. The producer issues certificate-bound access tokens (RFC 8705), so the token only works
together with the certificate that obtained it.

Only the Python standard library is used.
"""

from __future__ import annotations

import base64
import json
import logging
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Optional

log = logging.getLogger("y1consumer")

SUBSCRIPTION_API = "Y1_RAI_Subscription/v1"
QUERY_API = "Y1_RAI_Query/v1"
SCOPES = ("Y1_RAI_Subscription", "Y1_RAI_Query")


class Y1Error(Exception):
    """A Y1 request failed. ``problem`` is the ProblemDetails object (or OAuth error) of the response."""

    def __init__(self, status: int, problem: dict):
        self.status = status
        self.problem = problem
        parts = [f"HTTP {status}"]
        for key in ("cause", "error", "detail", "error_description", "title"):
            if problem.get(key):
                parts.append(str(problem[key]))
        for p in problem.get("invalidParams") or []:
            parts.append(f"[{p.get('param')}: {p.get('reason', '')}]")
        super().__init__(" ".join(parts))


def tls_context(ca: Optional[str], cert: Optional[str] = None, key: Optional[str] = None) -> ssl.SSLContext:
    """TLS 1.2+ client context: verify the server with ``ca``, present ``cert``/``key`` (mutual TLS)."""
    ctx = ssl.create_default_context(cafile=ca)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    if cert:
        ctx.load_cert_chain(cert, key)
    return ctx


class Y1Client:
    """Client of the Y1 service APIs exposed by a Near-RT RIC (for example y1prod).

    :param api_root: ``{apiRoot}`` of the producer, e.g. ``https://ric.example:8443``.
    :param ca, cert, key: CA bundle that signed the producer certificate, and the consumer certificate/key.
    :param client_id, client_secret: OAuth 2.0 client credentials. Without ``client_id`` no token is
        requested (only useful against a producer started with ``--insecure``).
    """

    def __init__(self, api_root: str, *, ca: Optional[str] = None, cert: Optional[str] = None,
                 key: Optional[str] = None, client_id: Optional[str] = None,
                 client_secret: Optional[str] = None, scopes: tuple = SCOPES, timeout: float = 5.0):
        self.api_root = api_root.rstrip("/")
        self.client_id = client_id
        self.client_secret = client_secret
        self.scopes = scopes
        self.timeout = timeout
        handlers = []
        if self.api_root.startswith("https:"):
            handlers.append(urllib.request.HTTPSHandler(context=tls_context(ca, cert, key)))
        self._opener = urllib.request.build_opener(*handlers)
        self._token: Optional[str] = None
        self._token_expiry = 0.0
        self._lock = threading.Lock()

    # ------------------------------------------------------------------ HTTP plumbing

    def _http(self, method: str, url: str, body: Optional[bytes] = None,
              headers: Optional[dict] = None) -> tuple[int, dict, Any]:
        """Send one request. Returns (status, headers, decoded JSON body or None)."""
        req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
        req.add_header("Accept", "application/json, application/problem+json")
        try:
            with self._opener.open(req, timeout=self.timeout) as res:
                status, hdrs, data = res.status, dict(res.headers), res.read()
        except urllib.error.HTTPError as err:   # 4xx / 5xx: the body is a ProblemDetails object
            with err:
                status, hdrs, data = err.code, dict(err.headers), err.read()
        hdrs = {k.lower(): v for k, v in hdrs.items()}
        try:
            payload = json.loads(data) if data else None
        except ValueError:
            payload = {"detail": data[:200].decode("utf-8", "replace")}
        return status, hdrs, payload

    def _call(self, method: str, path: str, body: Any = None) -> tuple[int, dict, Any]:
        """Authorized Y1 call. On ``401`` the token is refreshed once and the request repeated."""
        data = json.dumps(body).encode() if body is not None else None
        with self._lock:
            for attempt in (1, 2):
                headers = {}
                if data is not None:
                    headers["Content-Type"] = "application/json"
                token = self.access_token(force=attempt == 2)
                if token:
                    headers["Authorization"] = f"Bearer {token}"
                status, hdrs, payload = self._http(method, f"{self.api_root}/{path}", data, headers)
                if status != 401 or not token:
                    break
                log.info("access token rejected (expired or revoked): requesting a new one")
        return status, hdrs, payload

    @staticmethod
    def _expect(status: int, payload: Any, *ok: int) -> None:
        if status not in ok:
            raise Y1Error(status, payload if isinstance(payload, dict) else {})

    # ------------------------------------------------------------------ OAuth 2.0

    def access_token(self, force: bool = False) -> Optional[str]:
        """OAuth 2.0 client credentials grant at ``{apiRoot}/oauth2/token`` (cached until near expiry)."""
        if not self.client_id:
            return None
        if self._token and not force and time.time() < self._token_expiry - 30:
            return self._token
        form = urllib.parse.urlencode({"grant_type": "client_credentials", "scope": " ".join(self.scopes)})
        cred = f"{urllib.parse.quote_plus(self.client_id)}:{urllib.parse.quote_plus(self.client_secret or '')}"
        headers = {"Content-Type": "application/x-www-form-urlencoded",
                   "Authorization": "Basic " + base64.b64encode(cred.encode()).decode()}
        status, _, payload = self._http("POST", f"{self.api_root}/oauth2/token", form.encode(), headers)
        self._expect(status, payload, 200)
        self._token = payload["access_token"]
        self._token_expiry = time.time() + float(payload.get("expires_in", 300))
        log.info("access token obtained (scope: %s, expires in %ss)", payload.get("scope"), payload.get("expires_in"))
        return self._token

    # ------------------------------------------------------------------ Y1_RAI_Subscription

    def subscribe(self, subscription: dict) -> tuple[str, dict]:
        """RAI_Subscribe: ``POST .../subscriptions`` → ``201``. Returns (subscriptionId, representation).

        The subscription id is the last path segment of the ``Location`` header."""
        status, hdrs, payload = self._call("POST", f"{SUBSCRIPTION_API}/subscriptions", subscription)
        self._expect(status, payload, 201)
        location = hdrs.get("location", "")
        sub_id = urllib.parse.urlsplit(location).path.rstrip("/").rsplit("/", 1)[-1]
        log.info("subscription created: %s", location)
        return sub_id, payload

    def update(self, subscription_id: str, subscription: dict) -> Optional[dict]:
        """RAI_Subscribe (modify): ``PUT .../subscriptions/{id}`` → ``200`` (or ``204``)."""
        status, _, payload = self._call("PUT", f"{SUBSCRIPTION_API}/subscriptions/{subscription_id}", subscription)
        self._expect(status, payload, 200, 204)
        return payload

    def unsubscribe(self, subscription_id: str) -> None:
        """RAI_Unsubscribe: ``DELETE .../subscriptions/{id}`` → ``204``."""
        status, _, payload = self._call("DELETE", f"{SUBSCRIPTION_API}/subscriptions/{subscription_id}")
        self._expect(status, payload, 204)

    # ------------------------------------------------------------------ Y1_RAI_Query

    def query(self, rai_type: str, rai_type_version: str, target_entities: list,
              expected_validity_periods: Optional[list] = None,
              filter_parameters: Optional[dict] = None) -> dict:
        """RAI_Query: ``GET .../analytics`` → ``200 RaiQueryResult``.

        Structured query parameters are sent JSON encoded, as in the 3GPP SBI APIs."""
        def enc(v: Any) -> str:
            return json.dumps(v, separators=(",", ":"))
        params = [("raiType", rai_type), ("raiTypeVersion", rai_type_version),
                  ("targetEntities", enc(target_entities))]
        if expected_validity_periods:
            params.append(("expectedValidityPeriods", enc(expected_validity_periods)))
        if filter_parameters:
            params.append(("filterParameters", enc(filter_parameters)))
        status, _, payload = self._call("GET", f"{QUERY_API}/analytics?{urllib.parse.urlencode(params)}")
        self._expect(status, payload, 200)
        return payload

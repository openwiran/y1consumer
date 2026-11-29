# y1consumer — an example O-RAN Y1 consumer

`y1consumer` shows how to write a **Y1 consumer**: an application (for example an Application Function) that
gets **RAN Analytics Information (RAI)** from a Near-RT RIC through the O-RAN Y1 interface. It works with
[y1prod](https://github.com/openwiran/y1prod), the Y1 producer for the uric near-RT RIC.

It's meant to be read. It uses only the Python standard library (3.9+), and the package and the example together are under 700 lines:

| File | What it shows |
|---|---|
| [y1consumer/client.py](y1consumer/client.py) | OAuth 2.0 client credentials over mutual TLS, plus the `Y1_RAI_Subscription` and `Y1_RAI_Query` calls |
| [y1consumer/notifications.py](y1consumer/notifications.py) | The mutual TLS HTTPS server that receives `RAI_Notify` and answers `204` |
| [y1consumer/rai.py](y1consumer/rai.py) | Builds `TargetEntity`, `RaiSubscription` and `FilterParameters` for *RAN performance analytics* and formats reports |
| [y1consumer/\_\_main\_\_.py](y1consumer/__main__.py) | The `y1consumer` command line tool |
| [examples/minimal_consumer.py](examples/minimal_consumer.py) | A complete consumer in about 40 lines |

## How a Y1 consumer works

```
 Y1 consumer                                                 Y1 producer (Near-RT RIC)
 ───────────                                                 ─────────────────────────
 1. POST {apiRoot}/oauth2/token          (mTLS, HTTP Basic) ─▶  access token, bound to the client certificate
 2. POST {apiRoot}/Y1_RAI_Subscription/v1/subscriptions     ─▶  201 Created, Location: …/subscriptions/{id}
 3.                    POST {notificationTargetAddress}     ◀─  RaiNotification every notificationPeriod
    204 No Content                                          ─▶
 4. GET  {apiRoot}/Y1_RAI_Query/v1/analytics?raiType=…      ─▶  200 RaiQueryResult            (optional, one-shot)
 5. PUT  …/subscriptions/{id}                               ─▶  200                           (optional, modify)
 6. DELETE …/subscriptions/{id}                             ─▶  204
```

* **Mutual TLS both ways.** The consumer checks the producer certificate against the operator CA and presents its
  own. For notifications the roles swap: the producer connects to the consumer's server and must present a
  certificate from the same CA. Development certificates carry both `serverAuth` and `clientAuth`.
* **Certificate-bound tokens.** y1prod binds each access token to the certificate that requested it (RFC 8705), so a
  stolen token is useless without the key. Scopes are `Y1_RAI_Subscription` and `Y1_RAI_Query`. When a call returns
  `401` (the token expired or was revoked), the client gets a new token and repeats the call once.
* **Target entities.** A consumer names UEs by `UeId` (AMF UE NGAP ID + GUAMI), optionally with an S-NSSAI. It
  knows these identities from the core network. The Near-RT RIC never reveals E2 nodes or cells (topology hiding).
* **Validity periods.** `expectedValidityPeriodsRelative` entries in milliseconds, relative to each notification:
  a negative start asks for **statistics** of the past, a positive start asks for a **prediction**. Predicted
  reports carry `confidence` (0–100).
* **Errors** are `ProblemDetails` objects. `Y1Error` exposes `status` and `problem`. For example,
  `problem["cause"] == "DATA_UNAVAILABLE"` means the RIC has no fresh measurements for any of the targets.
* **Termination.** The producer can end a subscription with a notification that has `terminationIndication: true`
  and `terminationCause` set to `UNKNOWN` or `OVERLOAD`. The consumer must then subscribe again or stop.

## Using the library

```python
from y1consumer import NotificationServer, Y1Client, rai

client = Y1Client("https://localhost:8443", ca="pki/ca.crt", cert="pki/consumer-1.crt",
                  key="pki/consumer-1.key", client_id="consumer-1", client_secret="consumer-1-secret")

server = NotificationServer(lambda n: print(n), "127.0.0.1", 9443,
                            cert="pki/consumer-1.crt", key="pki/consumer-1.key", ca="pki/ca.crt").start()

ue = rai.target_entity(1, "001", "01", "010040", sst=1)          # or rai.parse_target("1@00101/010040#1")
sub_id, _ = client.subscribe(rai.subscription(
    [ue], server.url(), period_ms=2000,
    validity_periods=[rai.validity_period(-2000, 2000), rai.validity_period(1000, 2000)],
    filters=rai.filter_parameters(["AVG_RLC_THROUGHPUT_DL", "AVG_PACKET_DELAY_DL"])))
...
client.query(rai.RAI_TYPE, rai.RAI_TYPE_VERSION, [ue])           # one-shot RAI_Query
client.unsubscribe(sub_id)
```

The notification handler runs on the server's request thread. If it raises an exception, the producer gets `500`
and counts a failed delivery. Keep the handler short: hand the data to a queue, as
[minimal_consumer.py](examples/minimal_consumer.py) does.

## Running against y1prod

Set up y1prod as its README describes: PKI, producer, uric and simulator. Then install this package:

```bash
pip install -e .
```

Run the following from the y1prod checkout, so that `pki/` is the directory `y1-pki` created.

Both the `y1consumer` command and the minimal example default to the settings of the y1prod quick start, so with a
standard deployment they need no options:

| Option | Default | Comes from |
|---|---|---|
| `--api-root` | `https://localhost:8443` | producer port in `examples/producer.json` |
| `--pki` | `pki` | `y1-pki --out pki`; the CA, certificate and key are `ca.crt`, `<client-id>.crt`, `<client-id>.key` |
| `--client-id` / `--client-secret` | `consumer-1` / `consumer-1-secret` | `consumers[]` in `examples/producer.json` |
| `--listen` | `127.0.0.1:9443` | notification server address |
| `--target` (repeatable) | `1@00101/010040` | UE 1 of the uric simulator |

Subscribe, print notifications until Ctrl-C, then unsubscribe. By default the subscription asks for the statistics
of the last period and a prediction for the next one (`--validity`):

```bash
y1consumer subscribe
```

```bash
y1consumer subscribe --target 1@00101/010040 --target 2@00101/010040#1 --period-ms 1000
```

```
[#1] 1@00101/010040           2026-11-29T07:39:46.124Z +1000ms measured           thpDL=2.1 Mbps delayDL=6ms distDL=[0,0,0,1,0,0,0,0]
[#1] 1@00101/010040           2026-11-29T07:39:48.124Z +1000ms predicted conf=48% thpDL=2.112 Mbps delayDL=6ms distDL=[0,0,0,1,0,0,0,0]
```

Run one query, here as `consumer-2`, which only has the `Y1_RAI_Query` scope:

```bash
y1consumer query --client-id consumer-2 --client-secret consumer-2-secret
```

Run the minimal example. It also takes `--period-ms` and `--count`:

```bash
python /path/to/y1consumer/examples/minimal_consumer.py
```

```bash
python /path/to/y1consumer/examples/minimal_consumer.py --target 2@00101/010040#1 --count 10
```

Port 9443 is also the default of y1prod's own `y1-consumer`. Stop that one first, or pass a different `--listen`.

Other `y1consumer` options: `--filters AVG_RLC_THROUGHPUT_DL,AVG_PACKET_DELAY_DL` (`analyticsSubsetFilters`),
`--bins 0,2,5,10,20` (delay histogram edges in ms), `--json` (raw notifications), `--duration N`, `--ca`, `--cert`,
`--key` (instead of `--pki`) and `--notify-url` (when the producer reaches the consumer at a different address).
Run `y1consumer subscribe --help` for the full list.

Target UEs are written `AMF_UE_NGAP_ID@MCCMNC/AMFID[#SST[-SD]]`. With the uric simulator, start it with `--churn 0`
so the UE identities stay stable. The UEs the producer currently knows are listed by its management API, which is
operator side and not part of Y1: `curl http://localhost:8090/api/targets`.

## Tests

```bash
python -m unittest discover -s tests -v
```

* `tests/test_unit.py` needs nothing else.
* `tests/test_e2e_y1prod.py` starts a real y1prod producer in-process with a fresh PKI, feeds it measurements
  through its ingest endpoint, and runs the library and the CLI against it: subscribe, notifications with statistics
  and predictions, update, unsubscribe, termination, query, and the 401/403/`DATA_UNAVAILABLE` errors. It's skipped
  when y1prod isn't installed. The producer needs only the standard library, so this is enough:
  `pip install --no-deps git+https://github.com/openwiran/y1prod`.

## Standards

ETSI TS 104 302 (Y1GAP), TS 104 303 (Y1AP: `Y1_RAI_Subscription` 1.0.0 and `Y1_RAI_Query` 1.0.0 over HTTP REST with
JSON), TS 104 304 (Y1TD: *RAN performance analytics* 1.1.0) and TS 104 104 (Y1 security: mutual TLS and OAuth 2.0).

## Not covered

* HTTP/1.1 only, because the standard library has no HTTP/2.
* One TLS connection per request (`urllib`). A production consumer would keep connections open.
* No automatic resubscription after a termination notification. The CLI just stops.
* Only the RAI type *RAN performance analytics*, the one y1prod implements.

## License

Apache License 2.0, like y1prod.

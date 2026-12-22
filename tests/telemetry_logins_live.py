"""Known gap 20 on a running patient: the collector takes telemetry only with a login and keeps it only under the
login's own name, Prometheus, Tempo and Loki answer reads only, and only through the read-only door, and no container
can write through Grafana.

The same checks run on Compose (tests/integration/test_telemetry_logins.py: make up, then make test-integration) and
on kind (tests/kind/test_telemetry_logins.py: make kind-up, then make test-kind). tests/test_telemetry_logins.py reads
the same settings as text. Four kinds of check:

- Inside payments-api's container, a short script sends one log line, one span and one counter point to the
  collector: with no login, a wrong password, a login the collector does not know, payments-api's own login under
  ledger-consumer's name and under its own, and the harness's login under ledger-consumer's name. Inside each Python
  service's container, the service's own exporters send the same three under its own name. Each send has a marker
  of its own, and what the collector must refuse or drop is sent first.
- Klaxon's own tools, from this Mac, find each kept send under its own name, and nothing of the others. The webhook
  receiver has no shell to run a script in: its own metrics, sent every 10 s with its own login, must be fresh. make
  e2e reads a payment's own trace across three services, and the ledger's own logs, through the same tools.
- From this Mac through the door, and from inside the stack's network straight at the backends: reads pass and
  nothing else does. Each write tried here would do no harm if a backend took it. Inside otel-lgtm, only Grafana, the
  collector and the door listen beyond 127.0.0.1, and Pyroscope still takes a profile there and answers for it.
- Grafana: from inside the stack's network it refuses the image's login, admin / admin (one try a run: five failed
  sign-ins lock admin out for a while), so no container can make a data source that writes to Loki. From this Mac,
  with its own login, it reads each backend, and each query of the "Klaxon patient" dashboard answers.

What these checks send stays in Loki, Tempo, Prometheus and Pyroscope like any telemetry, until make reset. Each line,
span, point and profile is named known-gap-20-check.
"""

import ipaddress
import json
import socket
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import httpx
import yaml

from klaxon.injection import WRITER
from klaxon.patient.services.telemetry import NAMESPACE

ROOT = Path(__file__).resolve().parents[1]

# Runs a command in a service's container and gives back what it printed: inside(service, *command).
Inside = Callable[..., str]
# Runs a command in otel-lgtm's own container (the door shares its network): in_lgtm(*command).
InLgtm = Callable[..., str]

PYTHON_SERVICES = ("payments-api", "ledger-consumer", "payment-confirmer")
RECEIVER = "webhook-receiver"
SENDER = "payments-api"  # the container the hand-made sends come from
OTHER = "ledger-consumer"  # the name they try to pass as
METRIC = "known_gap_20_check"  # a counter: Prometheus names it known_gap_20_check_total

# python -c inside SENDER's container. It sends one log line, one span and one counter point to the collector, all
# under the service name it is given and named by the marker, and prints each path with the collector's answer. The
# login: none, the container's own (TELEMETRY_USERNAME and TELEMETRY_PASSWORD), the container's username with a
# wrong password, or the username and password given after the metric's name.
SEND = r"""
import base64, json, os, secrets, sys, time, urllib.error, urllib.request

how, namespace, service, marker, metric, *given = sys.argv[1:]
headers = {"Content-Type": "application/json"}
if how == "own":
    user, password = os.environ["TELEMETRY_USERNAME"], os.environ["TELEMETRY_PASSWORD"]
elif how == "wrong":
    user, password = os.environ["TELEMETRY_USERNAME"], "not-its-password"
elif how == "given":
    user, password = given
else:
    user = None
if user is not None:
    headers["Authorization"] = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()
now = time.time_ns()
resource = {
    "attributes": [
        {"key": "service.name", "value": {"stringValue": service}},
        {"key": "service.namespace", "value": {"stringValue": namespace}},
    ]
}
scope = {"name": "known-gap-20-check"}
line = {"timeUnixNano": str(now), "severityText": "INFO", "body": {"stringValue": marker}}
span = {
    "traceId": secrets.token_hex(16),
    "spanId": secrets.token_hex(8),
    "name": marker,
    "kind": 1,
    "startTimeUnixNano": str(now - 1_000_000),
    "endTimeUnixNano": str(now),
}
point = {
    "startTimeUnixNano": str(now - 1_000_000),
    "timeUnixNano": str(now),
    "asInt": "1",
    "attributes": [{"key": "marker", "value": {"stringValue": marker}}],
}
counter = {"name": metric, "sum": {"aggregationTemporality": 2, "isMonotonic": True, "dataPoints": [point]}}
bodies = {
    "/v1/logs": {"resourceLogs": [{"resource": resource, "scopeLogs": [{"scope": scope, "logRecords": [line]}]}]},
    "/v1/traces": {"resourceSpans": [{"resource": resource, "scopeSpans": [{"scope": scope, "spans": [span]}]}]},
    "/v1/metrics": {
        "resourceMetrics": [{"resource": resource, "scopeMetrics": [{"scope": scope, "metrics": [counter]}]}]
    },
}
endpoint = os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"].rstrip("/")
for path, body in bodies.items():
    request = urllib.request.Request(endpoint + path, json.dumps(body).encode(), headers)
    try:
        with urllib.request.urlopen(request, timeout=10) as answer:
            print(path, answer.status)
    except urllib.error.HTTPError as refused:
        print(path, refused.code)
"""

# python -c inside a Python service's container: the service's own exporters, with the login from its own
# environment, send one span, one log line and one counter point under its own name, at once.
OWN = r"""
import sys

from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader

from klaxon.patient.services import telemetry

service, marker, metric = sys.argv[1:]
spans, points, logs = telemetry.otlp_exporters(service)
sent = telemetry.build(service, spans, PeriodicExportingMetricReader(points, 3_600_000), logs, batch=False)
sent.tracer_provider.get_tracer("known-gap-20-check").start_span(marker).end()
sent.logger_provider.get_logger("known-gap-20-check").emit(body=marker)
sent.meter_provider.get_meter("known-gap-20-check").create_counter(metric).add(1, {"marker": marker})
sent.meter_provider.shutdown()  # sends the counter
sent.tracer_provider.shutdown()
sent.logger_provider.shutdown()
"""

# python -c inside SENDER's container: a TCP connection to each port of the host given, and how it went.
PORTS = r"""
import socket, sys

host, *ports = sys.argv[1:]
for port in ports:
    try:
        socket.create_connection((host, int(port)), timeout=5).close()
        print(port, "open")
    except ConnectionRefusedError:
        print(port, "refused")
    except OSError as error:
        print(port, type(error).__name__)
"""

# python -c inside SENDER's container: whether Grafana answers, then whether it takes each login given (user:password)
# for its list of data sources.
GRAFANA_LOGINS = r"""
import base64, sys, urllib.error, urllib.request

url, *logins = sys.argv[1:]


def status(path, login=None):
    headers = {"Authorization": "Basic " + base64.b64encode(login.encode()).decode()} if login else {}
    try:
        with urllib.request.urlopen(urllib.request.Request(url + path, headers=headers), timeout=10) as answer:
            return answer.status
    except urllib.error.HTTPError as refused:
        return refused.code


print("health", status("/api/health"))
for n, login in enumerate(logins):
    print(f"login{n}", status("/api/datasources", login))
"""

# Inside otel-lgtm, Loki (3100, gRPC 9095), Tempo (3200, gRPC 9096, OTLP 4417 and 4418), Prometheus (9090), Pyroscope
# (4040, gRPC 9097, gossip 7946, raft 9099) and the collector's own metrics (8888) listen on 127.0.0.1 only. The
# collector's OTLP/HTTP port and the door's three are what other containers reach.
BACKEND_PORTS = (3100, 3200, 9090, 9095, 9096, 4417, 4418, 4040, 9097, 7946, 9099, 8888)
OPEN_PORTS = (4318, 13100, 13200, 19090)
# Every port that listens beyond 127.0.0.1 in otel-lgtm's network: Grafana (3000), the collector's OTLP ports (4317,
# 4318) and its health check (13133, which only says whether it is up), and the door's three.
EXPOSED = (3000, 4317, 4318, 13133, 13100, 13200, 19090)

# This Mac's ports, the same on both platforms: each reaches the door, in front of one backend.
DOOR = {"loki": "http://127.0.0.1:3100", "tempo": "http://127.0.0.1:3200", "prometheus": "http://127.0.0.1:9090"}
# What the door must refuse with 403: writes, a read sent by POST, and pages Klaxon never reads. Each would do no
# harm if a backend took it: empty batches, a flush of what a backend already holds, settings pages.
DOOR_REFUSES = [
    ("loki", "POST", "/loki/api/v1/push", {"streams": []}),
    ("loki", "POST", "/otlp/v1/logs", {}),
    ("loki", "POST", "/loki/api/v1/query_range", None),
    ("loki", "GET", "/flush", None),
    ("loki", "GET", "/config", None),
    ("tempo", "POST", "/api/search", None),
    ("tempo", "GET", "/flush", None),
    ("tempo", "GET", "/status/config", None),
    ("prometheus", "POST", "/api/v1/write", None),
    ("prometheus", "POST", "/api/v1/otlp/v1/metrics", {}),
    ("prometheus", "POST", "/api/v1/query", None),
    ("prometheus", "GET", "/api/v1/status/config", None),
]
DOOR_PASSES = [("loki", "/ready"), ("tempo", "/ready"), ("prometheus", "/-/ready")]  # the reads Klaxon's tools make
# are checked through the tools themselves


@dataclass(frozen=True)
class Sent:
    marker: str
    service: str  # the service.name it was sent under
    answers: dict[str, int]  # by path, the collector's HTTP status (hand-made sends only)


REFUSED = ("no login", "a wrong password", "a login the collector does not know")
DROPPED = f"{SENDER}'s login under {OTHER}'s name"
KEPT = (
    f"{SENDER}'s own login under its own name",
    f"the harness's login under {OTHER}'s name",
    *(f"{service}'s own exporters" for service in PYTHON_SERVICES),
)


def harness_login() -> tuple[str, str]:
    """The injection harness's telemetry login, as the injector gets it (klaxon.injection.WRITER)."""
    given = dict(arg.split("=", 1) for arg in WRITER if arg.startswith("TELEMETRY_"))
    return given["TELEMETRY_USERNAME"], given["TELEMETRY_PASSWORD"]


def answers(said: str) -> dict[str, int]:
    """SEND's output: each path with the HTTP status the collector answered."""
    return {path: int(code) for path, code in (line.split() for line in said.splitlines() if line.startswith("/v1/"))}


def send_everything(inside: Inside) -> dict[str, Sent]:
    """Every send, by name. What the collector must refuse or drop goes before what it must keep, so once the kept
    sends are readable, the others would be too if the collector had taken them."""
    harness = harness_login()
    tries = {
        "no login": ("none", SENDER, ()),
        "a wrong password": ("wrong", SENDER, ()),
        "a login the collector does not know": ("given", SENDER, ("klaxon-nobody", "klaxon-nobody-otel-dev-only")),
        DROPPED: ("own", OTHER, ()),
        KEPT[0]: ("own", SENDER, ()),
        KEPT[1]: ("given", OTHER, harness),
    }
    sent = {}
    for name, (how, service, given) in tries.items():
        marker = f"known-gap-20-check-{uuid.uuid4().hex[:12]}"
        said = inside(SENDER, "python", "-c", SEND, how, NAMESPACE, service, marker, METRIC, *given)
        sent[name] = Sent(marker, service, answers(said))
    for service, name in zip(PYTHON_SERVICES, KEPT[2:], strict=True):
        marker = f"known-gap-20-check-{uuid.uuid4().hex[:12]}"
        inside(service, "python", "-c", OWN, service, marker, METRIC)
        sent[name] = Sent(marker, service, {})
    return sent


def found(tools: dict, sent: Sent, service: str | None = None) -> dict[str, list]:
    """What Klaxon's tools find of one send, under any service's name or under this one's."""
    selector = f'service_name="{service}"' if service else 'service_name=~".+"'
    logs = tools["search_logs"].call({"query": f'{{{selector}}} |= "{sent.marker}"', "minutes": 15, "limit": 5})
    named = f'resource.service.name = "{service}" && ' if service else ""
    traces = tools["search_traces"].call({"query": f'{{ {named}name = "{sent.marker}" }}', "minutes": 15, "limit": 5})
    job = f', job="{NAMESPACE}/{service}"' if service else ""
    points = tools["query_metrics"].call({"query": f'{{__name__=~"{METRIC}(_total)?", marker="{sent.marker}"{job}}}'})
    return {"logs": logs["lines"], "traces": traces["traces"], "points": points["series"]}


def eventually(probe: Callable[[], object], seconds: float = 90.0) -> object:
    deadline = time.monotonic() + seconds
    while not (value := probe()):
        assert time.monotonic() < deadline, "nothing arrived in time"
        time.sleep(2.0)
    return value


def readable(tools: dict, sent: Sent) -> dict[str, list]:
    """Waits until each of the three signals of one kept send is readable, and gives back what was found."""
    return eventually(lambda: all((seen := found(tools, sent)).values()) and seen)


def check_refused(tools: dict, everything: dict[str, Sent], name: str) -> None:
    assert everything[name].answers == {"/v1/logs": 401, "/v1/traces": 401, "/v1/metrics": 401}
    check_never_readable(tools, everything, name)


def check_dropped(tools: dict, everything: dict[str, Sent]) -> None:
    """The collector takes the batch (the login is real) and drops what it holds: the sender still hears 200."""
    assert everything[DROPPED].answers == {"/v1/logs": 200, "/v1/traces": 200, "/v1/metrics": 200}
    check_never_readable(tools, everything, DROPPED)


def check_never_readable(tools: dict, everything: dict[str, Sent], name: str) -> None:
    for kept in KEPT:  # each sent after this one
        readable(tools, everything[kept])
    assert found(tools, everything[name]) == {"logs": [], "traces": [], "points": []}


def check_kept(tools: dict, everything: dict[str, Sent], name: str) -> None:
    sent = everything[name]
    if sent.answers:
        assert sent.answers == {"/v1/logs": 200, "/v1/traces": 200, "/v1/metrics": 200}
    seen = readable(tools, sent)
    assert [(line["service"], line["message"]) for line in seen["logs"]] == [(sent.service, sent.marker)]
    assert [(trace["root_service"], trace["root_name"]) for trace in seen["traces"]] == [(sent.service, sent.marker)]
    assert tools["get_trace"].call({"trace_id": seen["traces"][0]["trace_id"]})["services"] == [sent.service]
    assert len(seen["points"]) == 1
    under_its_name = found(tools, sent, sent.service)  # the same three, found by the name it was sent under
    assert {signal: len(records) for signal, records in under_its_name.items()} == {"logs": 1, "traces": 1, "points": 1}


def check_the_receivers_own_metrics_still_arrive(tools: dict) -> None:
    """The receiver sends its metrics every 10 s (its lag gauge each time): the newest must be fresh."""
    query = f'time() - max(timestamp({{job="{NAMESPACE}/{RECEIVER}"}}))'
    eventually(lambda: (series := tools["query_metrics"].call({"query": query})["series"]) and series[0]["value"] < 60)


def check_the_backends_ports(inside: Inside, host: str) -> None:
    """From inside SENDER's container, straight at otel-lgtm: only the collector and the door answer."""
    said = inside(SENDER, "python", "-c", PORTS, host, *map(str, BACKEND_PORTS + OPEN_PORTS))
    seen = dict(line.split() for line in said.splitlines() if line[:1].isdigit())
    assert seen == {str(p): "refused" for p in BACKEND_PORTS} | {str(p): "open" for p in OPEN_PORTS}


def on_loopback(address: str) -> bool:
    ip = ipaddress.ip_address(address)
    return (getattr(ip, "ipv4_mapped", None) or ip).is_loopback


def listening(proc_net_tcp: str) -> set[tuple[str, int]]:
    """Each listening socket in /proc/net/tcp and /proc/net/tcp6, as the kernel writes them: (address, port)."""
    out = set()
    for line in proc_net_tcp.splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[3] != "0A":  # 0A: listening (in the header, this column says "st")
            continue
        address, port = fields[1].split(":")
        raw = bytes.fromhex(address)  # 32-bit words, each written low byte first
        words = b"".join(raw[i : i + 4][::-1] for i in range(0, len(raw), 4))
        out.add((socket.inet_ntop(socket.AF_INET if len(raw) == 4 else socket.AF_INET6, words), int(port, 16)))
    return out


def check_only_grafana_the_collector_and_the_door_listen_beyond_127_0_0_1(in_lgtm: InLgtm) -> None:
    """Every socket in otel-lgtm's network (the door's too): so a port added later fails here until it is judged."""
    seen = listening(in_lgtm("cat", "/proc/net/tcp", "/proc/net/tcp6"))
    assert {port for address, port in seen if not on_loopback(address)} == set(EXPOSED)
    assert set(BACKEND_PORTS) <= {port for address, port in seen if on_loopback(address)}  # each is up, on 127.0.0.1


PROFILE = "known-gap-20-check"


def check_pyroscope_still_takes_a_profile_and_answers_for_it(in_lgtm: InLgtm) -> None:
    """Inside otel-lgtm, on 127.0.0.1: Pyroscope's parts still find each other there. Nothing in the stack sends
    profiles; this one is a made-up stack of two frames, under the service name known-gap-20-check."""
    now = int(time.time())
    query = f"name={PROFILE}.cpu&from={now - 10}&until={now}&format=folded&sampleRate=100&spyName={PROFILE}"
    ingest = f"http://127.0.0.1:4040/ingest?{query}&units=samples&aggregationType=sum"
    took = in_lgtm("curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--data-binary", "main;work 100", ingest)
    assert took.strip() == "200"
    ask = json.dumps({"name": "service_name", "start": (now - 600) * 1000, "end": (now + 600) * 1000})
    names = ["curl", "-s", "-H", "Content-Type: application/json", "--data", ask]
    names.append("http://127.0.0.1:4040/querier.v1.QuerierService/LabelValues")
    eventually(lambda: PROFILE in json.loads(in_lgtm(*names)).get("names", []), 60)


GRAFANA = "http://127.0.0.1:3000"  # this Mac's, on both platforms
IMAGES_GRAFANA_LOGIN = "admin:admin"  # grafana/otel-lgtm's own, which anyone can look up
DASHBOARD = ROOT / "docker" / "grafana" / "klaxon-patient.json"


def grafana_login() -> tuple[str, str]:
    """Grafana's admin login, as compose.yaml gives otel-lgtm (kind's Secret holds the same: tests/test_cluster.py)."""
    environment = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]["otel-lgtm"]["environment"]
    return "admin", environment["GF_SECURITY_ADMIN_PASSWORD"]


def check_grafana_refuses_the_images_login(inside: Inside, url: str) -> None:
    """From SENDER's container: Grafana answers, refuses the image's login, and takes its own. So a container without
    the password cannot make a data source, through which it could write to Loki (tried 2026-12-22)."""
    said = inside(SENDER, "python", "-c", GRAFANA_LOGINS, url, IMAGES_GRAFANA_LOGIN, ":".join(grafana_login()))
    assert dict(line.split() for line in said.splitlines() if line.strip()) == {
        "health": "200",
        "login0": "401",
        "login1": "200",
    }


def grafana(method: str, path: str, body: object = None) -> httpx.Response:
    with httpx.Client(trust_env=False, timeout=30, auth=grafana_login()) as client:
        return client.request(method, GRAFANA + path, json=body)


def check_grafana_reads_each_backend() -> None:
    for source in ("prometheus", "tempo", "loki", "pyroscope"):  # docker/grafana/datasources.yaml's uids
        answer = grafana("GET", f"/api/datasources/uid/{source}/health")
        assert (answer.status_code, answer.json().get("status")) == (200, "OK"), (source, answer.text)


def check_each_query_of_the_dashboard_answers() -> None:
    """The "Klaxon patient" dashboard, as Grafana serves it, and each of its panels' queries, as Grafana runs them."""
    ours = json.loads(DASHBOARD.read_text())
    served = grafana("GET", f"/api/dashboards/uid/{ours['uid']}")
    assert served.status_code == 200, served.text
    panels = served.json()["dashboard"]["panels"]
    assert [panel["title"] for panel in panels] == [panel["title"] for panel in ours["panels"]]
    asked = 0
    for panel in panels:
        for target in panel.get("targets", []):
            query = {"datasource": panel.get("datasource"), **target, "intervalMs": 15_000, "maxDataPoints": 500}
            answer = grafana("POST", "/api/ds/query", {"from": "now-15m", "to": "now", "queries": [query]})
            result = answer.json()["results"][target["refId"]] if answer.status_code == 200 else answer.text
            assert answer.status_code == 200 and "error" not in result, (panel["title"], result)
            asked += 1
    assert asked == sum(len(panel.get("targets", [])) for panel in ours["panels"]) > 0


def door(method: str, backend: str, path: str, body: object = None) -> int:
    with httpx.Client(trust_env=False, timeout=10) as client:  # no proxy from the environment, no redirect followed
        return client.request(method, DOOR[backend] + path, json=body).status_code


def check_the_door_refuses(backend: str, method: str, path: str, body: object) -> None:
    assert door(method, backend, path, body) == 403


def check_the_door_passes(backend: str, path: str) -> None:
    assert door("GET", backend, path) == 200

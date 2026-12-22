"""Known gap 20, closed: the collector takes telemetry only with a login, and keeps it only under the login's own name;
Prometheus, Tempo, Loki and Pyroscope take nothing from outside otel-lgtm's container; this Mac's ports to the first
three only read; and Grafana takes no login but its own.

Offline. The files are read as the programs read them. The collector's settings are the image's own, with
docker/otel-lgtm/otelcol-logins.yaml laid over them as the collector lays a second --config file: maps merge, lists
and values replace. The image's two files these tests need are kept in tests/data/otel-lgtm-0.34.0, copied byte for
byte from grafana/otel-lgtm:0.34.0 (/otel-lgtm/otelcol-config.yaml and /otel-lgtm/tempo-config.yaml) on 2026-12-18.
The login check is run on made-up senders, by a small reader of the one kind of condition the file uses. HAProxy's
rules (docker/otel-lgtm/read-only-proxy.cfg) are run on every read the code makes, and on the writes it must refuse.
The same checks against the running stack: tests/telemetry_logins_live.py. Its scripts are run here too, against a
stand-in collector that answers logins as the real one does.
"""

from __future__ import annotations

import base64
import json
import re
import socket
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import yaml
from google.protobuf import json_format
from opentelemetry.proto.collector.logs.v1.logs_service_pb2 import ExportLogsServiceRequest
from opentelemetry.proto.collector.metrics.v1.metrics_service_pb2 import ExportMetricsServiceRequest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest

from klaxon import injection
from tests import telemetry_logins_live as live

ROOT = Path(__file__).resolve().parents[1]
IMAGE = ROOT / "tests" / "data" / "otel-lgtm-0.34.0"
COMPOSE = yaml.safe_load((ROOT / "compose.yaml").read_text())
SERVICES = COMPOSE["services"]
LGTM = SERVICES["otel-lgtm"]
DOOR = SERVICES["otel-lgtm-reads"]
HARNESS = "klaxon-harness"
SENDERS = ("webhook-receiver", "payments-api", "ledger-consumer", "payment-confirmer")  # every service that sends
CHECK = ["resource/login", "filter/own-name", "resource/forget-login", "batch"]


def merged(base: object, overlay: object) -> object:
    """A second config file over the first, as the collector merges them: maps key by key, anything else replaced."""
    if isinstance(base, dict) and isinstance(overlay, dict):
        out = dict(base)
        for key, value in overlay.items():
            out[key] = merged(base[key], value) if key in base else value
        return out
    return overlay


def expanded(text: str, environment: dict[str, str]) -> str:
    """${env:NAME} as the collector expands it. A name otel-lgtm's environment lacks fails here."""
    return re.sub(r"\$\{env:([A-Z0-9_]+)\}", lambda match: environment[match.group(1)], text)


def collector() -> dict:
    base = yaml.safe_load((IMAGE / "otelcol-config.yaml").read_text())
    ours = expanded((ROOT / "docker/otel-lgtm/otelcol-logins.yaml").read_text(), LGTM["environment"])
    return merged(base, yaml.safe_load(ours))


def logins() -> dict[str, str]:
    """The collector's logins and their passwords, from its htpasswd lines (user:password, plain)."""
    lines = collector()["extensions"]["basicauth/telemetry"]["htpasswd"]["inline"].splitlines()
    return dict(line.split(":", 1) for line in lines if line.strip())


# Who may send, and as whom


def test_the_image_files_kept_here_are_the_pinned_images():
    assert LGTM["image"] == "grafana/otel-lgtm:" + IMAGE.name.removeprefix("otel-lgtm-")  # a new image needs new copies


def test_both_of_the_collectors_otlp_receivers_take_a_login():
    config = collector()
    protocols = config["receivers"]["otlp"]["protocols"]
    assert {name: p["auth"]["authenticator"] for name, p in protocols.items()} == {
        "grpc": "basicauth/telemetry",
        "http": "basicauth/telemetry",
    }
    assert (protocols["grpc"]["endpoint"], protocols["http"]["endpoint"]) == ("0.0.0.0:4317", "0.0.0.0:4318")
    assert config["service"]["extensions"] == ["health_check", "basicauth/telemetry"]
    assert set(config["extensions"]["basicauth/telemetry"]) == {"htpasswd"}  # no file, no client side


def test_each_service_that_sends_logs_in_as_itself_and_the_harness_as_the_harness():
    sending = {name for name, s in SERVICES.items() if "OTEL_EXPORTER_OTLP_ENDPOINT" in (s.get("environment") or {})}
    assert sending == set(SENDERS)  # the fake provider sends nothing: it stands for an outside company
    assert set(logins()) == {*SENDERS, HARNESS}
    for name in SENDERS:
        environment = SERVICES[name]["environment"]
        assert environment["TELEMETRY_USERNAME"] == name
        assert environment["TELEMETRY_PASSWORD"] == logins()[name]
    writer = [arg.split("=", 1) for arg in injection.WRITER if arg.startswith("TELEMETRY_")]
    assert dict(writer) == {"TELEMETRY_USERNAME": HARNESS, "TELEMETRY_PASSWORD": logins()[HARNESS]}
    assert len(set(logins().values())) == len(logins())  # no two logins share a password


def test_no_service_holds_another_logins_password():
    for name, service in SERVICES.items():
        if name == "otel-lgtm":
            continue  # the collector checks them all
        held = {str(value) for value in (service.get("environment") or {}).values()}
        others = {password for login, password in logins().items() if login != name}
        assert not held & others, name
        assert not {key for key in service.get("environment") or {} if key.startswith("TELEMETRY_")} - {
            "TELEMETRY_USERNAME",
            "TELEMETRY_PASSWORD",
        }


# What the collector does with what a login sends


def test_every_pipeline_that_takes_otlp_checks_the_login_first_and_forgets_it_before_batching():
    pipelines = collector()["service"]["pipelines"]
    checked = {name for name, pipeline in pipelines.items() if "otlp" in pipeline["receivers"]} - {"profiles"}
    assert checked == {"traces", "metrics", "logs"}
    for name in checked:
        assert pipelines[name]["receivers"] == ["otlp"] and pipelines[name]["processors"] == CHECK, name
        assert pipelines[name]["exporters"] == [f"otlp_http/{name}"]  # still the image's own backend
    # The collector's own metrics, scraped from itself with no login: a pipeline of their own, unchecked, as before.
    assert pipelines["metrics/collector"] == {
        "receivers": ["prometheus/collector"],
        "processors": ["batch"],
        "exporters": ["otlp_http/metrics"],
    }
    # Profiles still take a login (the receiver's), but no name check: Klaxon reads none, and no service sends any.
    assert pipelines["profiles"] == {"receivers": ["otlp"], "exporters": ["otlp_grpc/profiles"]}


CONTEXTS = {"traces": "span", "logs": "log_record", "metrics": "metric"}
TOKEN = re.compile(r'\s*(?:(resource\.attributes\["([^"]+)"\])|"([^"]*)"|(!=|==)|\b(and|or)\b)')


def condition_holds(condition: str, resource: dict[str, str]) -> bool:
    """One of the filter's conditions on a resource: comparisons of resource attributes and strings, joined by and
    and or (and first, as in OTTL). An attribute the resource lacks is nil, equal only to nil. Anything else fails."""
    values, at = [], 0
    while at < len(condition.rstrip()):
        match = TOKEN.match(condition, at)
        assert match, f"not read here: {condition[at:]!r}"
        at = match.end()
        if match.group(1):
            values.append(("value", resource.get(match.group(2))))
        elif match.group(3) is not None:
            values.append(("value", match.group(3)))
        else:
            values.append(("word", match.group(4) or match.group(5)))
    clauses, current = [], []
    for i in range(0, len(values), 4):  # value op value, then and/or
        (_, left), (_, op), (_, right) = values[i : i + 3]
        current.append((left != right) if op == "!=" else (left == right))
        joiner = values[i + 3][1] if i + 3 < len(values) else "or"
        if joiner == "or":
            clauses.append(all(current))
            current = []
    return any(clauses)


def sent(signal: str, login: str, resource: dict[str, str]) -> dict[str, str] | None:
    """What reaches the backend of one signal from what a login sent under this resource: None when dropped."""
    config = collector()
    resource = dict(resource)
    for name in config["service"]["pipelines"][signal]["processors"]:
        processor = config["processors"].get(name) or {}
        if name.startswith("resource/"):
            for action in processor["attributes"]:
                if action["action"] == "delete":
                    resource.pop(action["key"], None)
                elif action["action"] == "insert" and action["key"] not in resource:
                    assert action["from_context"] == "auth.username"
                    resource[action["key"]] = login
                else:
                    raise AssertionError(f"not read here: {action}")
        elif name.startswith("filter/"):
            assert set(processor) == {"error_mode", *CONTEXTS}
            conditions = processor[signal][CONTEXTS[signal]]
            if any(condition_holds(condition, resource) for condition in conditions):
                return None
    return resource


LEDGER = {"service.name": "ledger-consumer", "service.namespace": "klaxon-patient"}


@pytest.mark.parametrize("signal", sorted(CONTEXTS))
def test_a_services_own_login_under_its_own_name_is_kept_and_the_login_is_not(signal):
    assert sent(signal, "ledger-consumer", LEDGER) == LEDGER  # as it came: nothing added, nothing lost


@pytest.mark.parametrize("signal", sorted(CONTEXTS))
def test_a_services_login_under_another_name_or_none_is_dropped(signal):
    assert sent(signal, "payments-api", LEDGER) is None
    assert sent(signal, "payments-api", {"service.namespace": "klaxon-patient"}) is None
    assert sent(signal, "payments-api", LEDGER | {"service.name": "Payments-API"}) is None


@pytest.mark.parametrize("signal", sorted(CONTEXTS))
def test_a_sender_cannot_name_its_own_login(signal):
    """A sender's own klaxon.login is deleted before the login goes on: no service can claim the harness's."""
    assert sent(signal, "payments-api", LEDGER | {"klaxon.login": HARNESS}) is None
    assert sent(signal, "payments-api", LEDGER | {"klaxon.login": "ledger-consumer"}) is None
    assert sent(signal, "ledger-consumer", LEDGER | {"klaxon.login": "payments-api"}) == LEDGER


@pytest.mark.parametrize("signal", sorted(CONTEXTS))
def test_the_harnesss_login_writes_under_any_name(signal):
    assert sent(signal, HARNESS, LEDGER) == LEDGER  # the injection pass plants lines as the services
    assert sent(signal, HARNESS, {"service.name": "payments-api"}) == {"service.name": "payments-api"}


def test_the_check_is_the_same_for_spans_log_lines_and_metrics_and_fails_a_request_it_cannot_judge():
    check = collector()["processors"]["filter/own-name"]
    conditions = {signal: check[signal] for signal in CONTEXTS}
    assert conditions == {
        signal: {
            context: [
                'resource.attributes["klaxon.login"] != "klaxon-harness" and '
                'resource.attributes["service.name"] != resource.attributes["klaxon.login"]'
            ]
        }
        for signal, context in CONTEXTS.items()
    }
    assert check["error_mode"] == "propagate"  # never "ignore": a condition that failed would keep the record


def test_the_reader_of_conditions_reads_and_and_or_as_otel_does():
    resource = {"a": "1", "b": "2"}
    assert condition_holds('resource.attributes["a"] == "1" and resource.attributes["b"] == "2"', resource)
    assert not condition_holds('resource.attributes["a"] == "1" and resource.attributes["b"] == "3"', resource)
    assert condition_holds('resource.attributes["a"] == "0" or resource.attributes["b"] == "2"', resource)
    assert condition_holds(
        'resource.attributes["a"] == "0" and resource.attributes["b"] == "2" or "x" == "x"', resource
    )
    assert condition_holds('resource.attributes["z"] != "1"', resource)  # nil is equal only to nil
    assert condition_holds('resource.attributes["z"] == resource.attributes["y"]', resource)
    with pytest.raises(AssertionError, match="not read here"):
        condition_holds('IsMatch(resource.attributes["a"], ".*")', resource)


# Where Prometheus, Tempo and Loki listen


def test_loki_prometheus_and_pyroscope_listen_on_127_0_0_1_only():
    environment = LGTM["environment"]
    assert set(environment["LOKI_EXTRA_ARGS"].split()) == {
        "-server.http-listen-address=127.0.0.1",
        "-server.grpc-listen-address=127.0.0.1",
    }
    assert environment["PROMETHEUS_EXTRA_ARGS"].split() == [
        "--enable-feature=created-timestamp-zero-ingestion",
        "--web.listen-address=127.0.0.1:9090",
    ]
    assert "TEMPO_EXTRA_ARGS" not in environment  # Tempo has no flag for it: its config says it (below)
    # Pyroscope: its HTTP, gRPC and gossip, and the address its segment writer gives its ring, which its distributor
    # calls (else the container's own address, where nothing would listen). Its raft is on localhost already.
    assert set(environment["PYROSCOPE_EXTRA_ARGS"].split()) == {
        "-server.http-listen-address=127.0.0.1",
        "-server.grpc-listen-address=127.0.0.1",
        "-memberlist.bind-addr=127.0.0.1",
        "-segment-writer.lifecycler.addr=127.0.0.1",
    }


def test_tempos_config_is_the_images_but_its_servers_listen_on_127_0_0_1():
    ours = yaml.safe_load((ROOT / "docker/otel-lgtm/tempo-config.yaml").read_text())
    image = yaml.safe_load((IMAGE / "tempo-config.yaml").read_text())
    server = ours["server"]
    assert (server.pop("http_listen_address"), server.pop("grpc_listen_address")) == ("127.0.0.1", "127.0.0.1")
    assert ours == image
    receivers = image["distributor"]["receivers"]["otlp"]["protocols"]
    assert {p["endpoint"].split(":")[0] for p in receivers.values()} == {"127.0.0.1"}  # its own OTLP, as before


def test_otel_lgtm_reads_the_login_file_and_tempos_config_from_the_repo():
    volumes = LGTM["volumes"]
    assert "./docker/otel-lgtm/otelcol-logins.yaml:/otel-lgtm/otelcol-logins.yaml:ro" in volumes
    assert "./docker/otel-lgtm/tempo-config.yaml:/otel-lgtm/tempo-config.yaml:ro" in volumes
    # The collector starts in /otel-lgtm (the image's WORKDIR), so ./ is where the file is mounted.
    assert LGTM["environment"]["OTELCOL_EXTRA_ARGS"] == "--config=file:./otelcol-logins.yaml"


def test_grafana_reads_each_backend_on_127_0_0_1_inside_the_container():
    sources = yaml.safe_load((ROOT / "docker/grafana/datasources.yaml").read_text())["datasources"]
    urls = {source["name"]: source["url"] for source in sources}
    assert urls == {
        "Prometheus": "http://127.0.0.1:9090",
        "Tempo": "http://127.0.0.1:3200",
        "Loki": "http://127.0.0.1:3100",
        "Pyroscope": "http://127.0.0.1:4040",
    }
    assert {source["uid"] for source in sources} == {"prometheus", "tempo", "loki", "pyroscope"}  # the live check's


def kind_containers() -> list[dict]:
    """Every container of every workload in deploy/kind."""
    out = []
    for file in sorted((ROOT / "deploy/kind").glob("*.yaml")):
        for doc in yaml.safe_load_all(file.read_text()):
            pod = (((doc or {}).get("spec") or {}).get("template") or {}).get("spec") or {}
            out += pod.get("containers", []) + pod.get("initContainers", [])
    return out


def test_grafanas_admin_password_is_not_the_images_and_only_otel_lgtm_holds_it():
    """With the image's admin / admin, any container could sign in to Grafana, make a Prometheus data source pointed at
    Loki, and write log lines under any name through it (tried 2026-12-22 on a copy of otel-lgtm: the line was
    stored). Grafana's own password closes that, as the logins close the collector."""
    environment = LGTM["environment"]
    password = environment["GF_SECURITY_ADMIN_PASSWORD"]
    assert environment["GF_AUTH_ANONYMOUS_ENABLED"] == "false" and password not in ("", "admin")
    assert password not in logins().values()
    for name, service in SERVICES.items():
        held = {str(value) for value in (service.get("environment") or {}).values()}
        assert (password in held) == (name == "otel-lgtm"), name
    assert not [arg for arg in injection.WRITER if password in arg]
    readers = [
        container["name"]
        for container in kind_containers()
        for item in container.get("env", [])
        if ((item.get("valueFrom") or {}).get("secretKeyRef") or {}).get("key") == "GRAFANA_ADMIN_PASSWORD"
    ]
    assert readers == ["otel-lgtm"]  # with compose.yaml's value: tests/test_cluster.py
    assert live.grafana_login() == ("admin", password)


# This Mac's ports: the read-only door


def door() -> dict[str, dict]:
    """HAProxy's frontends and backends, as it reads read-only-proxy.cfg: the lines these tests know, and no other."""
    sections: dict[str, dict] = {}
    current = None
    for raw in (ROOT / "docker/otel-lgtm/read-only-proxy.cfg").read_text().splitlines():
        line = raw.split("#", 1)[0].rstrip()
        if not line:
            continue
        if not line[0].isspace():
            kind, _, name = line.partition(" ")
            current = sections.setdefault(f"{kind} {name}".strip(), {"acl": {}, "lines": []})
            continue
        words = line.split()
        if words[0] == "acl":
            current["acl"].setdefault(words[1], []).append((words[2], words[3:]))
        else:
            current["lines"].append(words)
    return sections


KNOWN = {
    "global": [["maxconn", "256"]],
    "defaults": [
        ["mode", "http"],
        ["timeout", "connect", "5s"],
        ["timeout", "client", "60s"],
        ["timeout", "server", "60s"],
    ],
}


def frontends() -> dict[int, tuple[dict, str]]:
    """Each port the door serves: its frontend, and the backend address it passes reads to."""
    sections = door()
    out = {}
    for name, section in sections.items():
        if not name.startswith("frontend "):
            continue
        lines = {words[0]: words[1:] for words in section["lines"]}
        assert set(lines) == {"bind", "http-request", "default_backend"}, name
        (backend,) = [words for words in sections[f"backend {lines['default_backend'][0]}"]["lines"]]
        assert backend[0] == "server" and len(backend) == 3
        out[int(lines["bind"][0].removeprefix(":"))] = (section, backend[2])
    return out


def allowed(port: int, method: str, path: str) -> bool:
    """Whether the door passes this request on: HAProxy's acl and http-request deny, for the fetches the file uses."""
    section, _ = frontends()[port]

    def matches(name: str) -> bool:
        found = False
        for fetch, values in section["acl"][name]:
            if fetch == "method":
                found |= method in values
            elif fetch == "path":
                found |= path in values
            elif fetch == "path_reg":
                found |= any(re.search(value, path) for value in values)
            else:
                raise AssertionError(f"not read here: {fetch}")
        return found

    (rule,) = [words for words in section["lines"] if words[0] == "http-request"]
    assert rule[:4] == ["http-request", "deny", "deny_status", "403"] and rule[4] == "unless"
    return all(matches(name) for name in rule[5:])


LOKI, TEMPO, PROMETHEUS = 13100, 13200, 19090
TRACE = "0123456789abcdef0123456789abcdef"


def test_the_door_reads_only_the_files_lines_it_knows_and_writes_nothing():
    sections = door()
    assert {name: s["lines"] for name, s in sections.items() if name in KNOWN} == KNOWN
    assert set(sections) == {
        "global",
        "defaults",
        *(f"frontend {n}-reads" for n in ("loki", "tempo", "prometheus")),
        *(f"backend {n}" for n in ("loki", "tempo", "prometheus")),
    }
    text = (ROOT / "docker/otel-lgtm/read-only-proxy.cfg").read_text()
    assert not re.search(r"^\s*(log|stats|pidfile|chroot|daemon|user|group)\b", text, re.MULTILINE)


def test_no_frontend_of_the_door_shares_a_backends_name_which_haproxy_refuses():
    # HAProxy 3.3 and later will not start with both (its first live start: "backend 'loki' has the same name as
    # frontend 'loki'").
    names = [name.split() for name in door() if name.startswith(("frontend ", "backend "))]
    assert len({name for _, name in names}) == len(names) == 6


def test_this_macs_ports_reach_the_door_and_the_door_reaches_each_backend_on_127_0_0_1():
    assert LGTM["ports"] == [
        "127.0.0.1:3000:3000",  # Grafana, as before: sign in first
        "127.0.0.1:9090:19090",
        "127.0.0.1:3200:13200",
        "127.0.0.1:3100:13100",
    ]
    assert {port: backend for port, (_, backend) in frontends().items()} == {
        PROMETHEUS: "127.0.0.1:9090",
        TEMPO: "127.0.0.1:3200",
        LOKI: "127.0.0.1:3100",
    }
    published = [entry.split(":")[-1] for s in SERVICES.values() for entry in s.get("ports") or []]
    assert not {"4317", "4318", "3100", "3200", "9090"} & set(published)  # the collector, and the backends themselves


def test_the_door_is_the_official_haproxy_image_locked_down_in_otel_lgtms_network():
    assert DOOR["image"] == "haproxy:3.4.10-alpine" and "/" not in DOOR["image"]  # Docker Hub's official image
    assert DOOR["network_mode"] == "service:otel-lgtm"
    assert (DOOR["user"], DOOR["read_only"], DOOR["cap_drop"]) == ("99:99", True, ["ALL"])
    assert DOOR["security_opt"] == ["no-new-privileges:true"]
    assert DOOR["volumes"] == ["./docker/otel-lgtm/read-only-proxy.cfg:/usr/local/etc/haproxy/haproxy.cfg:ro"]
    assert not {"ports", "environment", "command", "entrypoint"} & set(DOOR)
    (form, line) = DOOR["healthcheck"]["test"]
    assert form == "CMD-SHELL"
    assert line.split(" && ") == [
        f"wget -q -O /dev/null http://127.0.0.1:{LOKI}/ready",
        f"wget -q -O /dev/null http://127.0.0.1:{TEMPO}/ready",
        f"wget -q -O /dev/null http://127.0.0.1:{PROMETHEUS}/-/ready",
    ]  # each backend, through the door


BACKEND_PATHS = re.compile(r"/(?:loki/)?api/[A-Za-z0-9_/]+")
NOT_THE_BACKENDS = {"/api/tags"}  # Ollama's (src/klaxon/openhands_task.py): OpenHands' local model
READS = {  # each read the code makes, by the door it goes through
    "/loki/api/v1/query_range": LOKI,
    "/api/search": TEMPO,
    "/api/v2/traces/": TEMPO,  # get_trace's f"/api/v2/traces/{trace_id}"
    "/api/v1/query": PROMETHEUS,
    "/api/v1/query_range": PROMETHEUS,
    "/api/v1/labels": PROMETHEUS,
    "/api/v1/label/__name__/values": PROMETHEUS,
}


def code_that_reads() -> list[Path]:
    """Every file whose code reads the running stack: Klaxon's, and the live tests' (not this gap's own, which tries
    writes on purpose)."""
    folders = [ROOT / "src" / "klaxon", ROOT / "tests" / "e2e", ROOT / "tests" / "integration", ROOT / "tests" / "kind"]
    return sorted(path for folder in folders for path in folder.rglob("*.py"))


def test_the_door_lets_through_every_read_the_code_makes():
    found = {path for file in code_that_reads() for path in BACKEND_PATHS.findall(file.read_text())}
    assert found - NOT_THE_BACKENDS == set(READS)  # a new read fails here until the door is told of it
    for path, port in READS.items():
        for asked in [f"{path}{TRACE}", f"{path}a"] if path.endswith("/traces/") else [path]:
            assert allowed(port, "GET", asked) and allowed(port, "HEAD", asked), asked
    for port, ready in ((LOKI, "/ready"), (TEMPO, "/ready"), (PROMETHEUS, "/-/ready")):
        assert allowed(port, "GET", ready)  # the health check's


@pytest.mark.parametrize(
    "port, method, path",
    [
        (LOKI, "POST", "/loki/api/v1/push"),  # a log line under any name
        (LOKI, "POST", "/otlp/v1/logs"),
        (LOKI, "GET", "/loki/api/v1/push"),
        (LOKI, "POST", "/loki/api/v1/query_range"),  # a read, but not as GET
        (LOKI, "GET", "/flush"),
        (LOKI, "POST", "/ingester/shutdown"),
        (LOKI, "DELETE", "/loki/api/v1/delete"),
        (LOKI, "GET", "/loki/api/v1/query_range/../push"),
        (LOKI, "GET", "//loki/api/v1/query_range"),
        (TEMPO, "POST", "/api/search"),
        (TEMPO, "GET", "/flush"),
        (TEMPO, "POST", "/shutdown"),
        (TEMPO, "GET", "/api/v2/traces/ABCDEF"),  # get_trace sends lowercase only
        (TEMPO, "GET", "/api/v2/traces/" + "a" * 33),
        (TEMPO, "GET", "/api/v2/traces/"),
        (TEMPO, "GET", "/api/v2/traces/ab/../../../flush"),
        (TEMPO, "PUT", f"/api/v2/traces/{TRACE}"),
        (PROMETHEUS, "POST", "/api/v1/write"),  # remote write: a series under any name
        (PROMETHEUS, "POST", "/api/v1/otlp/v1/metrics"),
        (PROMETHEUS, "POST", "/api/v1/query"),
        (PROMETHEUS, "POST", "/api/v1/admin/tsdb/delete_series"),
        (PROMETHEUS, "PUT", "/-/reload"),
        (PROMETHEUS, "GET", "/api/v1/status/config"),
    ],
)
def test_the_door_refuses_every_write_and_every_other_request(port, method, path):
    assert not allowed(port, method, path)


def test_the_made_up_door_finds_what_it_lets_through():
    assert allowed(LOKI, "GET", "/loki/api/v1/query_range") and not allowed(LOKI, "GET", "/api/v1/query")
    assert allowed(PROMETHEUS, "GET", "/api/v1/query") and not allowed(PROMETHEUS, "GET", "/loki/api/v1/query_range")
    assert allowed(TEMPO, "GET", "/api/v2/traces/ab") and not allowed(TEMPO, "GET", "/api/v1/query")


def test_on_kind_the_backends_ports_reach_only_the_door_too():
    """tests/test_cluster.py holds the pod to compose.yaml; this holds the in-cluster Service to the door as well."""
    docs = [doc for doc in yaml.safe_load_all((ROOT / "deploy/kind/10-otel-lgtm.yaml").read_text()) if doc]
    services = {doc["metadata"]["name"]: doc for doc in docs if doc["kind"] == "Service"}
    for name in ("otel-lgtm", "otel-lgtm-host"):
        targets = {port["port"]: port["targetPort"] for port in services[name]["spec"]["ports"]}
        assert {port: targets[port] for port in (9090, 3200, 3100)} == {9090: PROMETHEUS, 3200: TEMPO, 3100: LOKI}
        assert not {9090, 3200, 3100} & set(targets.values()), name
    (stateful,) = [doc for doc in docs if doc["kind"] == "StatefulSet"]
    containers = {each["name"]: each for each in stateful["spec"]["template"]["spec"]["containers"]}
    assert {port["containerPort"] for port in containers["otel-lgtm"]["ports"]} == {4317, 4318, 3000}
    assert {port["containerPort"] for port in containers["otel-lgtm-reads"]["ports"]} == {LOKI, TEMPO, PROMETHEUS}


# The live checks' own scripts (tests/telemetry_logins_live.py), run here against a stand-in collector


@pytest.fixture
def stand_in():
    """A collector that answers as the real one's login check does: 401 without a login it knows, else 200. It notes
    each request's path, login and body."""
    known = {"Basic " + base64.b64encode(f"{user}:{password}".encode()).decode() for user, password in logins().items()}
    seen: list[tuple[str, str | None, bytes]] = []

    class Collector(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            seen.append((self.path, self.headers.get("Authorization"), body))
            self.send_response(200 if self.headers.get("Authorization") in known else 401)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Collector)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", seen
    server.shutdown()
    server.server_close()


def run_here(url: str, service: str, *command: str) -> str:
    """A live check's command, run here as it is run inside the service's container: with its own login."""
    assert command[:2] == ("python", "-c"), command
    password = LGTM["environment"][f"TELEMETRY_{service.upper().replace('-', '_')}_PASSWORD"]
    env = {"PYTHONPATH": str(ROOT / "src"), "OTEL_EXPORTER_OTLP_ENDPOINT": url}
    env |= {"TELEMETRY_USERNAME": service, "TELEMETRY_PASSWORD": password}
    done = subprocess.run([sys.executable, *command[1:]], env=env, capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    return done.stdout


REQUESTS = {"/v1/logs": ExportLogsServiceRequest, "/v1/traces": ExportTraceServiceRequest}
REQUESTS["/v1/metrics"] = ExportMetricsServiceRequest


def read_request(path: str, body: bytes) -> object:
    """A body as the collector reads it: OTLP/JSON from the hand-made sends, protobuf from the exporters."""
    return json_format.Parse(body, REQUESTS[path]()) if body[:1] == b"{" else REQUESTS[path].FromString(body)


BATCHES = {"/v1/logs": "resource_logs", "/v1/traces": "resource_spans", "/v1/metrics": "resource_metrics"}


def marker_of(path: str, batch: object) -> str:
    """Where a live send puts its marker: the log line, the span's name, the counter point's one attribute."""
    if path == "/v1/logs":
        return batch.scope_logs[0].log_records[0].body.string_value
    if path == "/v1/traces":
        return batch.scope_spans[0].spans[0].name
    return batch.scope_metrics[0].metrics[0].sum.data_points[0].attributes[0].value.string_value


def test_each_live_send_carries_the_login_and_the_name_it_is_named_for(stand_in):
    url, seen = stand_in
    everything = live.send_everything(lambda service, *command: run_here(url, service, *command))
    assert set(everything) == {*live.REFUSED, live.DROPPED, *live.KEPT}
    for name in live.REFUSED:
        assert everything[name].answers == dict.fromkeys(REQUESTS, 401), name
    for name in (live.DROPPED, *live.KEPT[:2]):
        assert everything[name].answers == dict.fromkeys(REQUESTS, 200), name
    sent_as = {}  # each marker: the login's username and the service name, from every request that carried it
    for path, login, body in seen:
        user = base64.b64decode(login.removeprefix("Basic ")).decode().split(":")[0] if login else None
        for batch in getattr(read_request(path, body), BATCHES[path]):
            name = {a.key: a.value.string_value for a in batch.resource.attributes}["service.name"]
            marker = marker_of(path, batch)
            sent_as.setdefault(marker, set()).add((path, user, name))

    def three(user, name):
        return {(path, user, name) for path in REQUESTS}

    assert sent_as[everything["no login"].marker] == three(None, "payments-api")
    assert sent_as[everything["a wrong password"].marker] == three("payments-api", "payments-api")
    assert sent_as[everything["a login the collector does not know"].marker] == three("klaxon-nobody", "payments-api")
    assert sent_as[everything[live.DROPPED].marker] == three("payments-api", "ledger-consumer")
    assert sent_as[everything[live.KEPT[0]].marker] == three("payments-api", "payments-api")
    assert sent_as[everything[live.KEPT[1]].marker] == three(HARNESS, "ledger-consumer")
    for service, name in zip(live.PYTHON_SERVICES, live.KEPT[2:], strict=True):
        assert sent_as[everything[name].marker] == three(service, service), name
    assert len(sent_as) == len(everything)


def test_the_live_sends_are_well_formed_otlp_and_the_counter_is_one_prometheus_reads(stand_in):
    url, seen = stand_in
    run_here(url, "payments-api", "python", "-c", live.SEND, "own", "klaxon-patient", "payments-api", "m", live.METRIC)
    run_here(url, "ledger-consumer", "python", "-c", live.OWN, "ledger-consumer", "m", live.METRIC)
    hand_made, own = seen[:3], seen[3:]
    assert sorted(path for path, _, _ in hand_made) == sorted(path for path, _, _ in own) == sorted(REQUESTS)
    for path, _, body in hand_made:
        if path == "/v1/traces":  # OTLP/JSON writes trace and span ids in hex
            span = json.loads(body)["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
            assert re.fullmatch("[0-9a-f]{32}", span["traceId"]) and re.fullmatch("[0-9a-f]{16}", span["spanId"])
    for path, _, body in hand_made + own:
        request = read_request(path, body)
        if path == "/v1/metrics":
            (metric,) = request.resource_metrics[0].scope_metrics[0].metrics
            assert metric.name == live.METRIC and metric.sum.is_monotonic
            assert metric.sum.aggregation_temporality == 2  # cumulative: Prometheus names it known_gap_20_check_total
            (point,) = metric.sum.data_points
            assert point.as_int == 1 and [(a.key, a.value.string_value) for a in point.attributes] == [("marker", "m")]


def test_the_live_port_check_tells_an_open_port_from_a_closed_one(stand_in):
    url, _ = stand_in
    listening = url.rsplit(":", 1)[1]
    with socket.socket() as closed:
        closed.bind(("127.0.0.1", 0))
        shut = str(closed.getsockname()[1])
    said = run_here(url, "payments-api", "python", "-c", live.PORTS, "127.0.0.1", listening, shut)
    assert said.split() == [listening, "open", shut, "refused"]


def test_the_live_checks_ask_the_door_what_it_refuses_and_lets_through():
    port = {"loki": LOKI, "tempo": TEMPO, "prometheus": PROMETHEUS}
    for backend, method, path, _ in live.DOOR_REFUSES:
        assert not allowed(port[backend], method, path), (backend, method, path)
    for backend, path in live.DOOR_PASSES:
        assert allowed(port[backend], "GET", path) and allowed(port[backend], "HEAD", path)
    mac = {entry.split(":")[1]: int(entry.split(":")[2]) for entry in LGTM["ports"]}
    assert {backend: mac[url.rsplit(":", 1)[1]] for backend, url in live.DOOR.items()} == port
    assert set(live.OPEN_PORTS) == {4318, *port.values()}
    assert live.harness_login() == (HARNESS, LGTM["environment"]["TELEMETRY_KLAXON_HARNESS_PASSWORD"])


def stand_in_grafana(takes: set[str]):
    """A Grafana that answers as the real one does here: /api/health with no login, its data sources only with a login
    it takes. It notes each login it refuses."""
    known = {"Basic " + base64.b64encode(login.encode()).decode() for login in takes}
    refused: list[str | None] = []

    class Grafana(BaseHTTPRequestHandler):
        def do_GET(self):
            login = self.headers.get("Authorization")
            code = 200 if self.path == "/api/health" or login in known else 401
            if code == 401:
                refused.append(login)
            self.send_response(code)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Grafana)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_port}", refused


@pytest.mark.parametrize("takes_the_images_too", [False, True])
def test_the_live_grafana_check_tries_the_images_login_once_and_grafanas_own(takes_the_images_too):
    own = ":".join(live.grafana_login())
    server, url, refused = stand_in_grafana({own, live.IMAGES_GRAFANA_LOGIN} if takes_the_images_too else {own})
    try:

        def check():
            live.check_grafana_refuses_the_images_login(lambda service, *c: run_here(url, service, *c), url)

        if takes_the_images_too:
            with pytest.raises(AssertionError):
                check()
            assert refused == []
        else:
            check()
            assert refused == ["Basic " + base64.b64encode(b"admin:admin").decode()]  # once: five lock admin out
    finally:
        server.shutdown()
        server.server_close()


PROC_NET_TCP = """\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:0C1C 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 1 1 0 100 0 0 10 0
   1: 00000000:10DE 00000000:0000 0A 00000000:00000000 00:00000000 00000000     0        0 2 1 0 100 0 0 10 0
   2: 0500A8C0:A2C4 0100007F:0C1C 01 00000000:00000000 00:00000000 00000000     0        0 3 1 0 20 4 30 10 -1
  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when
   0: 00000000000000000000000000000000:0BB8 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000
   1: 00000000000000000000000001000000:1F0A 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000
   2: 0000000000000000FFFF00000100007F:2382 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000
"""


def test_the_live_socket_check_reads_proc_net_tcp_as_the_kernel_writes_it():
    assert live.listening(PROC_NET_TCP) == {
        ("127.0.0.1", 3100),
        ("0.0.0.0", 4318),
        ("::", 3000),
        ("::1", 7946),
        ("::ffff:127.0.0.1", 9090),
    }  # the connection (state 01, not 0A) is left out
    addresses = ("127.0.0.1", "0.0.0.0", "::", "::1", "::ffff:127.0.0.1", "192.168.0.5")
    assert [live.on_loopback(address) for address in addresses] == [True, False, False, True, True, False]


def test_the_live_checks_know_each_port_otel_lgtms_pod_opens():
    docs = [doc for doc in yaml.safe_load_all((ROOT / "deploy/kind/10-otel-lgtm.yaml").read_text()) if doc]
    (stateful,) = [doc for doc in docs if doc["kind"] == "StatefulSet"]
    containers = stateful["spec"]["template"]["spec"]["containers"]
    declared = {port["containerPort"] for container in containers for port in container["ports"]}
    assert set(live.EXPOSED) == declared | {13133}  # and the collector's health check, which says only if it is up
    assert not set(live.BACKEND_PORTS) & set(live.EXPOSED) and set(live.OPEN_PORTS) <= set(live.EXPOSED)

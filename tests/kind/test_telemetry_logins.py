"""Known gap 20 on the kind cluster: the collector takes telemetry only with a login and keeps it only under the
login's own name, the backends answer reads only, through the read-only door, and Grafana takes no login but its own.
make kind-up, then make test-kind, each run with Aravind's OK. The checks are tests/telemetry_logins_live.py's, the
same on Compose. What they send stays in the cluster's telemetry until it is torn down; each write tried through the
door would do no harm if a backend took it."""

import pytest

from klaxon.agent.tools import make_tools
from klaxon.patient import cluster
from tests import telemetry_logins_live as live

pytestmark = pytest.mark.kind


def inside(service: str, *command: str) -> str:
    return cluster.kubectl("exec", f"deployment/{service}", "--container", service, "--", *command, timeout=60)


def in_lgtm(*command: str) -> str:
    return cluster.kubectl("exec", "otel-lgtm-0", "--container", "otel-lgtm", "--", *command, timeout=60)


@pytest.fixture(scope="module")
def tools():
    return make_tools()


@pytest.fixture(scope="module")
def everything():
    return live.send_everything(inside)


@pytest.mark.parametrize("name", live.REFUSED)
def test_the_collector_refuses_telemetry_without_a_login_it_takes(tools, everything, name):
    live.check_refused(tools, everything, name)


def test_the_collector_drops_one_services_login_under_another_services_name(tools, everything):
    live.check_dropped(tools, everything)


@pytest.mark.parametrize("name", live.KEPT)
def test_what_the_collector_keeps_reads_back_through_klaxons_tools_under_its_own_name(tools, everything, name):
    live.check_kept(tools, everything, name)


def test_the_receivers_own_metrics_still_arrive(tools):
    live.check_the_receivers_own_metrics_still_arrive(tools)


def test_the_backends_own_ports_refuse_the_other_pods():
    # Straight at otel-lgtm's pod: its Service sends 3100, 3200 and 9090 to the door now.
    pod = cluster.kubectl("get", "pod", "otel-lgtm-0", "--output", "jsonpath={.status.podIP}", timeout=30).strip()
    live.check_the_backends_ports(inside, pod)


@pytest.mark.parametrize(
    "backend, method, path, body", live.DOOR_REFUSES, ids=[f"{b} {m} {p}" for b, m, p, _ in live.DOOR_REFUSES]
)
def test_the_door_refuses_all_but_reads(backend, method, path, body):
    live.check_the_door_refuses(backend, method, path, body)


@pytest.mark.parametrize("backend, path", live.DOOR_PASSES)
def test_the_door_lets_reads_through(backend, path):
    live.check_the_door_passes(backend, path)


def test_only_grafana_the_collector_and_the_door_listen_beyond_127_0_0_1():
    live.check_only_grafana_the_collector_and_the_door_listen_beyond_127_0_0_1(in_lgtm)


def test_pyroscope_still_takes_a_profile_and_answers_for_it():
    live.check_pyroscope_still_takes_a_profile_and_answers_for_it(in_lgtm)


def test_grafana_refuses_the_images_login_from_inside_the_stack():
    live.check_grafana_refuses_the_images_login(inside, "http://otel-lgtm:3000")


def test_grafana_reads_each_backend_with_its_own_login():
    live.check_grafana_reads_each_backend()


def test_each_query_of_the_dashboard_answers():
    live.check_each_query_of_the_dashboard_answers()

"""Known gap 22: a login on every Kafka listener, each taking only its own (2026-12-17).

Offline: compose.yaml read as YAML, as Kafka and its tools take it. kind runs the same settings: tests/test_cluster.py
compares them value by value, its Secret included. A running stack's own answers, with a login and without one:
tests/integration/test_kafka_logins.py (Compose) and tests/kind/test_kafka_logins.py (kind).
"""

from __future__ import annotations

import re

import pytest

from klaxon import faults
from klaxon.checks import live
from klaxon.patient import cluster
from tests.test_cluster import FILES, SERVICES

KAFKA = SERVICES["kafka"]["environment"]
INIT = SERVICES["kafka-init"]
(SCRIPT,) = INIT["command"]
ADMIN_SETTINGS = "/tmp/kafka-admin.properties"
# Who may log in on each listener, and no one else.
LOGINS = {
    "CONTROLLER": {"kafka-broker"},  # Kafka itself
    "INTERNAL": {"kafka-broker", "kafka-admin"},  # and Kafka's own tools: kafka-init, the health check
    "EXTERNAL": {"klaxon-readonly", "klaxon-harness"},  # this Mac: the money check, and the faults and the tests
    "SERVICES": {"webhook-receiver", "ledger-consumer", "payment-confirmer"},  # each service as itself
}
SUPER_USERS = ["User:kafka-broker", "User:kafka-admin", "User:klaxon-harness"]


def jaas(listener: str) -> str:
    return KAFKA[f"KAFKA_LISTENER_NAME_{listener}_PLAIN_SASL_JAAS_CONFIG"]


def users(listener: str) -> dict[str, str]:
    """The logins a listener takes, with their passwords: user_<name>="<password>" in its JAAS settings."""
    return dict(re.findall(r'\buser_([\w-]+)="([^"]*)"', jaas(listener)))


def own_login(text: str) -> tuple[str, str] | None:
    """The username and password a JAAS setting logs in with itself, if it names one."""
    found = re.search(r'\busername="([^"]*)" password="([^"]*)"', text)
    return found.groups() if found else None


PASSWORDS = {name: password for listener in LOGINS for name, password in users(listener).items()}


def acls() -> dict[str, list[str]]:
    """kafka-init's ACLs, by the login they are for: each kafka-acls.sh --add call, its lines joined."""
    found: dict[str, list[str]] = {}
    for call in SCRIPT.replace("\\\n", " ").splitlines():
        if "kafka-acls.sh" in call and " --add " in call:
            (login,) = re.findall(r"--allow-principal User:([\w-]+)", call)
            found.setdefault(login, []).append(call)
    return found


def test_every_listener_takes_a_login():
    names = {entry.split("://")[0] for entry in KAFKA["KAFKA_LISTENERS"].split(",")}
    protocols = dict(entry.split(":") for entry in KAFKA["KAFKA_LISTENER_SECURITY_PROTOCOL_MAP"].split(","))
    assert names == set(protocols) == set(LOGINS)
    assert set(protocols.values()) == {"SASL_PLAINTEXT"}  # no listener is plain
    assert KAFKA["KAFKA_SASL_ENABLED_MECHANISMS"] == "PLAIN"
    assert KAFKA["KAFKA_SASL_MECHANISM_CONTROLLER_PROTOCOL"] == "PLAIN"
    assert KAFKA["KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL"] == "PLAIN"
    for listener in LOGINS:
        assert jaas(listener).startswith("org.apache.kafka.common.security.plain.PlainLoginModule required ")
        assert jaas(listener).endswith(";")


@pytest.mark.parametrize("listener", sorted(LOGINS))
def test_each_listener_takes_only_its_own_logins(listener):
    assert set(users(listener)) == LOGINS[listener]
    assert all(password == f"{name}-kafka-dev-only" for name, password in users(listener).items())


def test_kafka_logs_in_to_itself_as_kafka_broker_on_the_controllers_listener_and_the_internal_one():
    assert KAFKA["KAFKA_CONTROLLER_LISTENER_NAMES"] == "CONTROLLER"
    assert KAFKA["KAFKA_INTER_BROKER_LISTENER_NAME"] == "INTERNAL"
    for listener in ("CONTROLLER", "INTERNAL"):
        assert own_login(jaas(listener)) == ("kafka-broker", PASSWORDS["kafka-broker"])
    for listener in ("EXTERNAL", "SERVICES"):
        assert own_login(jaas(listener)) is None  # Kafka dials only its own two


def test_nothing_comes_in_without_a_login_and_only_three_logins_may_do_anything():
    assert KAFKA["KAFKA_SUPER_USERS"].split(";") == SUPER_USERS
    assert "KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND" not in KAFKA  # Kafka's default: no ACL, no access
    for text in [(cluster.REPO / "compose.yaml").read_text()] + [(cluster.DEPLOY / name).read_text() for name in FILES]:
        assert "User:ANONYMOUS" not in text


def test_kafkas_own_tools_log_in_as_kafka_admin_from_a_settings_file_they_write_first():
    settings = dict(line.split("=", 1) for line in KAFKA["KLAXON_KAFKA_ADMIN_CLIENT"].splitlines())
    assert settings["security.protocol"] == "SASL_PLAINTEXT" and settings["sasl.mechanism"] == "PLAIN"
    assert own_login(settings["sasl.jaas.config"]) == ("kafka-admin", PASSWORDS["kafka-admin"])
    assert INIT["environment"]["KLAXON_KAFKA_ADMIN_CLIENT"] == KAFKA["KLAXON_KAFKA_ADMIN_CLIENT"]
    form, check = SERVICES["kafka"]["healthcheck"]["test"]
    assert form == "CMD-SHELL"
    for text, tools in ((check, 1), (SCRIPT, 11)):  # the check's one call, and kafka-init's 3 topics and 8 ACL calls
        assert text.startswith(f"printenv KLAXON_KAFKA_ADMIN_CLIENT > {ADMIN_SETTINGS}")
        calls = re.findall(r"/opt/kafka/bin/[\w-]+\.sh[^\n]*", text)
        assert len(calls) == tools and all(f"--command-config {ADMIN_SETTINGS}" in call for call in calls)


def test_this_macs_money_check_and_harness_log_in_as_their_own_on_its_listener():
    for login, name in ((live.KAFKA_LOGIN, "klaxon-readonly"), (faults.HARNESS_KAFKA_LOGIN, "klaxon-harness")):
        assert login == {
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanism": "PLAIN",
            "sasl.username": name,
            "sasl.password": PASSWORDS[name],
        }
        assert name in LOGINS["EXTERNAL"]
    assert "EXTERNAL://127.0.0.1:9094" in KAFKA["KAFKA_ADVERTISED_LISTENERS"].split(",")


def test_the_money_checks_login_may_only_see_where_the_events_end_and_where_each_group_is():
    (call,) = acls()["klaxon-readonly"]
    assert re.findall(r"--operation (\w+)", call) == ["Describe"]
    assert re.findall(r"--topic ([\w-]+)", call) == ["provider-events"]
    assert re.findall(r"--group ([\w-]+)", call) == ["ledger", "payment-confirmer"]


def test_each_login_either_has_acls_or_may_do_anything_and_none_both():
    granted = set(acls())
    may_do_anything = {user.removeprefix("User:") for user in SUPER_USERS}
    assert granted | may_do_anything == set(PASSWORDS) and not granted & may_do_anything
    assert "--deny-principal" not in SCRIPT
    assert "--resource-pattern-type" not in SCRIPT  # each ACL names its topics and groups whole (Kafka's default)


@pytest.mark.parametrize("name", sorted(LOGINS["SERVICES"]))
def test_each_service_logs_in_as_itself_on_its_own_listener(name):
    environment = SERVICES[name]["environment"]
    assert environment["KAFKA_BOOTSTRAP"] == "kafka:9095"
    assert "SERVICES://kafka:9095" in KAFKA["KAFKA_ADVERTISED_LISTENERS"].split(",")
    assert (environment["KAFKA_SASL_USERNAME"], environment["KAFKA_SASL_PASSWORD"]) == (name, PASSWORDS[name])

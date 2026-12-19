"""Known gap 22 on the kind cluster: every Kafka listener takes a login, and each takes only its own. make kind-up,
then make test-kind, each run with Aravind's OK. The checks are tests/kafka_logins_live.py's, the same on Compose.
Each try from inside Kafka writes its own settings file in /tmp and removes it. Each change tried from this Mac is
one Kafka must refuse, made so that it would do no harm if Kafka took it."""

import pytest

from klaxon.checks.live import KAFKA_LOGIN
from klaxon.patient import cluster
from tests import kafka_logins_live as live

pytestmark = pytest.mark.kind


def inside_kafka(*command: str) -> str:
    return cluster.kubectl("exec", "statefulset/kafka", "--", *command, timeout=60)


@pytest.mark.parametrize("port, user, takes", live.CASES)
def test_each_listener_takes_only_its_own_logins(port, user, takes):
    live.check_listener(inside_kafka, port, user, takes)


def test_nothing_comes_in_from_this_mac_without_a_login():
    live.check_nothing_comes_in_from_this_mac_without_a_login()


@pytest.mark.parametrize(
    "login",
    [
        KAFKA_LOGIN | {"sasl.password": "not-its-password"},
        KAFKA_LOGIN | {"sasl.username": "ledger-consumer", "sasl.password": "ledger-consumer-kafka-dev-only"},
    ],
    ids=["a wrong password", "a service's own login"],
)
def test_a_login_this_macs_listener_does_not_take_is_refused(login):
    live.check_a_login_this_macs_listener_does_not_take_is_refused(login)


def test_the_money_checks_login_and_the_harnesss_are_taken_from_this_mac():
    live.check_the_money_checks_login_and_the_harnesss_are_taken_from_this_mac()


def test_the_money_checks_login_sees_where_the_events_end_and_where_each_group_is():
    live.check_the_money_checks_login_sees_where_the_events_end_and_where_each_group_is()


def test_the_money_checks_login_writes_no_event():
    live.check_the_money_checks_login_writes_no_event()


def test_the_money_checks_login_reads_no_message():
    live.check_the_money_checks_login_reads_no_message()


def test_the_money_checks_login_moves_no_group():
    live.check_the_money_checks_login_moves_no_group()


def test_the_money_checks_login_sees_no_acl():
    live.check_the_money_checks_login_sees_no_acl()

"""Known gap 22 on a running patient: every Kafka listener takes a login, and each takes only its own.

The same checks run on Compose (tests/integration/test_kafka_logins.py: make up, then make test-integration) and on
kind (tests/kind/test_kafka_logins.py: make kind-up, then make test-kind). tests/test_kafka_logins.py reads the same
logins from compose.yaml and deploy/kind as text. Two kinds of check:

- Inside Kafka's own container, Kafka's own tool tries each listener with no login, with a login that listener does
  not take, and with one it takes. Each try writes its client settings to a file of its own in /tmp and removes it.
- From this Mac, through 127.0.0.1:9094 (both platforms map it to Kafka's EXTERNAL listener), the way the money
  check, the tests and the faults come in: nothing without a login, and the money check's login may only see where
  the events end and where each group is.
"""

import time
import uuid
from collections.abc import Callable

from confluent_kafka import (
    OFFSET_BEGINNING,
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    AdminClient,
    ResourcePatternType,
    ResourceType,
)

from klaxon.checks.live import KAFKA_LOGIN
from klaxon.faults import HARNESS_KAFKA_LOGIN
from klaxon.patient.services.kafka_io import CONFIRMER_GROUP, EVENTS_TOPIC, LEDGER_GROUP, consumer_lag, end_offsets

MAC = "127.0.0.1:9094"

# Kafka's own tool inside its container, with client settings made of the arguments after the port. It prints what
# the tool said and how it ended ("exit=N"), and always ends well itself, so docker or kubectl does not fail.
TOOL = (
    'port=$1; shift; f=$(mktemp); printf "%s\\n" "$@" > "$f"; '
    'KAFKA_HEAP_OPTS=-Xmx64m /opt/kafka/bin/kafka-topics.sh --bootstrap-server "localhost:$port" '
    '--command-config "$f" --list 2>&1; echo "exit=$?"; rm -f "$f"'
)
# A login a listener does not take fails at once. No login at all waits for these, so they are short.
QUICK = ("request.timeout.ms=2000", "default.api.timeout.ms=4000")

# Each listener by its port: no login, a real login that the listener does not take (each with its own password,
# which another listener does take), and one it takes. The controller's listener takes only Kafka's own login
# (kafka-broker): that Kafka starts and is healthy at all shows it takes that one, so it is not tried here.
CASES = [
    (9092, None, False),
    (9092, "ledger-consumer", False),
    (9092, "kafka-admin", True),
    (9093, None, False),
    (9093, "kafka-admin", False),
    (9094, None, False),
    (9094, "ledger-consumer", False),
    (9094, "klaxon-readonly", True),
    (9095, None, False),
    (9095, "klaxon-harness", False),
    (9095, "ledger-consumer", True),
]


def tool_settings(user: str | None) -> tuple[str, ...]:
    """Kafka's own tool's client settings: no login at all, or this login with its password."""
    if user is None:
        return ("security.protocol=PLAINTEXT", *QUICK)
    jaas = "org.apache.kafka.common.security.plain.PlainLoginModule required"
    jaas += f' username="{user}" password="{user}-kafka-dev-only";'
    return ("security.protocol=SASL_PLAINTEXT", "sasl.mechanism=PLAIN", f"sasl.jaas.config={jaas}", *QUICK)


def check_listener(inside_kafka: Callable[..., str], port: int, user: str | None, takes: bool) -> None:
    """One try of one listener from inside Kafka's container, by kafka-topics.sh --list."""
    said = inside_kafka("sh", "-c", TOOL, "sh", str(port), *tool_settings(user))
    if takes:
        assert "exit=0" in said and EVENTS_TOPIC in said, said
        return
    assert "exit=0" not in said and EVENTS_TOPIC not in said, said
    if user is not None:
        assert "Authentication failed" in said, said  # refused for its login, not for being slow


def as_kafka_admin(tool: str, *args: str) -> tuple[str, ...]:
    """One of Kafka's own tools, as a command to run inside Kafka's container, logged in as kafka-admin the way
    kafka-init and the health check are: from KLAXON_KAFKA_ADMIN_CLIENT, written first to a file of its own."""
    script = 'f=$(mktemp) && printenv KLAXON_KAFKA_ADMIN_CLIENT > "$f" && "$@" --command-config "$f"; s=$?'
    return ("sh", "-c", script + '; rm -f "$f"; exit $s', "sh", f"/opt/kafka/bin/{tool}", *args)


def admin(login: dict[str, str] | None, errors: list | None = None) -> AdminClient:
    config = dict(login or {}) | {"bootstrap.servers": MAC}
    if errors is not None:
        config["error_cb"] = errors.append
    return AdminClient(config)


def check_nothing_comes_in_from_this_mac_without_a_login() -> None:
    try:
        topics = admin(None).list_topics(timeout=5).topics
    except KafkaException:
        return
    raise AssertionError(f"Kafka answered this Mac with no login: {sorted(topics)}")


def check_a_login_this_macs_listener_does_not_take_is_refused(login: dict[str, str]) -> None:
    errors: list = []
    client = admin(login, errors)
    try:
        topics = client.list_topics(timeout=5).topics
    except KafkaException:
        topics = None
    client.poll(1)  # hands over librdkafka's errors
    assert topics is None, f"Kafka answered {login['sasl.username']}: {sorted(topics)}"
    assert KafkaError._AUTHENTICATION in {error.code() for error in errors}, errors


def check_the_money_checks_login_and_the_harnesss_are_taken_from_this_mac() -> None:
    for login in (KAFKA_LOGIN, HARNESS_KAFKA_LOGIN):
        assert EVENTS_TOPIC in admin(login).list_topics(timeout=10).topics, login["sasl.username"]


def check_the_money_checks_login_sees_where_the_events_end_and_where_each_group_is() -> None:
    assert sorted(end_offsets(MAC, EVENTS_TOPIC, login=KAFKA_LOGIN)) == [0, 1, 2]
    for group in (LEDGER_GROUP, CONFIRMER_GROUP):
        assert sorted(consumer_lag(MAC, group, EVENTS_TOPIC, login=KAFKA_LOGIN)) == [0, 1, 2], group


def check_the_money_checks_login_writes_no_event() -> None:
    """If Kafka took it, both consumers would dead-letter it, unsigned (known gap 2): nothing would be booked."""
    reports: list = []
    producer = Producer(KAFKA_LOGIN | {"bootstrap.servers": MAC, "message.timeout.ms": 10_000})
    producer.produce(
        EVENTS_TOPIC,
        b"klaxon-readonly may not write this",
        key="gap-22-check",
        on_delivery=lambda e, m: reports.append(e),
    )
    assert producer.flush(15) == 0
    assert [error and error.code() for error in reports] == [KafkaError.TOPIC_AUTHORIZATION_FAILED], reports


def check_the_money_checks_login_reads_no_message() -> None:
    """From the start of each partition, with a group of its own that it may not use either: Kafka refuses the read."""
    reader = Consumer(
        KAFKA_LOGIN
        | {"bootstrap.servers": MAC, "group.id": f"gap-22-check-{uuid.uuid4().hex[:8]}", "enable.auto.commit": False}
    )
    reader.assign([TopicPartition(EVENTS_TOPIC, partition, OFFSET_BEGINNING) for partition in range(3)])
    said, deadline = [], time.monotonic() + 20
    try:
        while KafkaError.TOPIC_AUTHORIZATION_FAILED not in said and time.monotonic() < deadline:
            msg = reader.poll(1.0)
            if msg is not None:
                said.append(msg.error().code() if msg.error() else "a message")
    finally:
        reader.close()
    assert KafkaError.TOPIC_AUTHORIZATION_FAILED in said and "a message" not in said, said


def check_the_money_checks_login_moves_no_group() -> None:
    """The ledger's place on partition 0, set to where it already is: if Kafka took it, nothing would move."""
    client = admin(KAFKA_LOGIN)
    where = [TopicPartition(EVENTS_TOPIC, 0)]
    [place] = (
        client.list_consumer_group_offsets([ConsumerGroupTopicPartitions(LEDGER_GROUP, where)])[LEDGER_GROUP]
        .result(10)
        .topic_partitions
    )
    same = ConsumerGroupTopicPartitions(LEDGER_GROUP, [TopicPartition(EVENTS_TOPIC, 0, max(place.offset, 0))])
    try:
        moved = client.alter_consumer_group_offsets([same])[LEDGER_GROUP].result(10)
        codes = [p.error.code() if p.error else None for p in moved.topic_partitions]
    except KafkaException as exc:
        codes = [exc.args[0].code()]
    assert codes == [KafkaError.GROUP_AUTHORIZATION_FAILED], codes


def check_the_money_checks_login_sees_no_acl() -> None:
    """Kafka refuses it: its own tool, with this login, says "needs DESCRIBE permission". librdkafka 2.16 hands that
    refusal to Python as an empty list, with no error. So the harness asks too, and must see the ACLs that are there."""
    every = AclBindingFilter(
        ResourceType.ANY, None, ResourcePatternType.ANY, None, None, AclOperation.ANY, AclPermissionType.ANY
    )
    # Each held until its answer comes: a client nothing holds is closed at once, and its request ends unanswered.
    harness, readonly = admin(HARNESS_KAFKA_LOGIN), admin(KAFKA_LOGIN)
    there = harness.describe_acls(every, request_timeout=10).result()
    assert KAFKA_LOGIN["sasl.username"] in {binding.principal.removeprefix("User:") for binding in there}, there
    try:
        seen = readonly.describe_acls(every, request_timeout=10).result()
    except KafkaException as exc:  # a librdkafka that hands the refusal over as an error
        assert exc.args[0].code() == KafkaError.CLUSTER_AUTHORIZATION_FAILED, exc
        return
    assert seen == [], f"the money check's login saw Kafka's ACLs: {seen}"

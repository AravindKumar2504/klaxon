"""The loop both consumers share: the provider's signature first, apply second, commit third, never skip a money event.

Tested here with the ledger's verb ("book"); the payment confirmer runs the same loop. Each message is signed as the
receiver forwards it (signed below), unless a test says otherwise.
"""

import json
import threading

import psycopg
import pytest
from confluent_kafka import KafkaException
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode

from klaxon.patient import signatures
from klaxon.patient.services.common import Heartbeat
from klaxon.patient.services.consumer import EventConsumer
from klaxon.patient.services.kafka_io import CONFIRMER_GROUP, DLQ_TOPIC, LEDGER_GROUP
from klaxon.patient.services.telemetry import kafka_trace_headers
from tests.services.fakes import FakeConsumer, FakeMessage, FakePublisher

SECRET = b"test-webhook-secret-not-real"
SIGNED_AT = 1_791_504_000


def signed(value, offset, partition=0, headers=None, secret=SECRET, timestamp=SIGNED_AT):
    """A message as the receiver writes it: the provider's signature over its exact bytes, in klaxon-signature."""
    signature = (signatures.FORWARDED_HEADER, signatures.sign(secret, timestamp, value).encode())
    return FakeMessage(value, offset, partition, headers=[*(headers or []), signature])


def event(n: int = 1, amount: int = 1999) -> bytes:
    return json.dumps(
        {
            "id": f"evt_{n:06d}",
            "type": "payment.succeeded",
            "created": 1_791_504_000,
            "data": {"payment_id": f"pay_{n:06d}", "amount_cents": amount, "currency": "usd"},
        }
    ).encode()


class Booker:
    """Books into a list. errors: exceptions to raise, one per call, before it starts succeeding."""

    def __init__(self, log: list[str], errors: list[Exception] | None = None) -> None:
        self.log = log
        self.errors = list(errors or [])
        self.booked: list[tuple[str, str]] = []

    def book(self, event, source):
        if self.errors:
            raise self.errors.pop(0)
        self.log.append(f"book {event.id}")
        self.booked.append((event.id, source))
        return "posted"


def consumer_for(
    messages, errors=None, dead_letters=None, heartbeat=None, bad_events="dead_letter", stop=None, secrets=(SECRET,)
):
    stop = stop or threading.Event()
    log: list[str] = []
    booker = Booker(log, errors)
    kafka = FakeConsumer(messages, stop, log)
    dead_letters = dead_letters or FakePublisher()
    worker = EventConsumer(
        kafka,
        booker.book,
        dead_letters,
        name=LEDGER_GROUP,
        verb="book",
        secrets=secrets,
        heartbeat=heartbeat,
        retry_delays=(0.0,),
        bad_events=bad_events,
    )
    return worker, kafka, booker, dead_letters, stop, log


class StopAfter(threading.Event):
    """A stop signal that arrives after this many waits: how a test ends a loop that would never end."""

    def __init__(self, waits: int) -> None:
        super().__init__()
        self.left = waits

    def wait(self, timeout=None) -> bool:
        self.left -= 1
        if self.left <= 0:
            self.set()
        return self.is_set()


def test_each_message_is_booked_and_only_then_committed():
    worker, kafka, booker, _, stop, log = consumer_for([signed(event(1), 5), signed(event(2), 6, 2)])
    worker.run(stop)
    assert log == ["book evt_000001", "commit 5", "book evt_000002", "commit 6"]
    assert booker.booked == [("evt_000001", "provider-events/0@5"), ("evt_000002", "provider-events/2@6")]


def test_an_unbookable_message_goes_to_the_dead_letter_topic_with_its_reason_then_is_committed():
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(b"{not json", 3)])
    worker.run(stop)
    [letter] = dead_letters.messages
    assert letter["topic"] == DLQ_TOPIC and letter["value"] == b"{not json"
    assert letter["headers"]["source"] == "provider-events/0@3"
    assert letter["headers"]["reason"].startswith("cannot book this event")
    assert booker.booked == [] and kafka.committed == [3]


def test_a_database_outage_retries_the_same_message_and_never_commits_it_early():
    outage = [psycopg.OperationalError("connection refused")] * 3
    worker, kafka, booker, _, stop, log = consumer_for([signed(event(1), 9)], errors=outage)
    worker.run(stop)
    assert log == ["book evt_000001", "commit 9"]  # three failures, then one booking, then one commit


def test_permissions_or_schema_problems_are_retried_too_not_dead_lettered():
    errors = [psycopg.errors.InsufficientPrivilege("permission denied for table entries")]
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(event(1), 1)], errors=errors)
    worker.run(stop)
    assert dead_letters.messages == [] and kafka.committed == [1]


def test_a_value_the_database_refuses_is_dead_lettered():
    errors = [psycopg.errors.NumericValueOutOfRange("bigint out of range")]
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(event(1), 4)], errors=errors)
    worker.run(stop)
    assert dead_letters.messages[0]["headers"]["reason"].startswith("database refused the values")
    assert kafka.committed == [4]


def test_shutting_down_while_retrying_leaves_the_message_uncommitted():
    worker, kafka, booker, _, stop, _ = consumer_for([], errors=[psycopg.OperationalError("down")])
    stop.set()  # the stop arrives while the booking is failing
    assert worker.handle(signed(event(1), 7), stop) is False
    assert kafka.committed == [] and booker.booked == []


def test_if_the_dead_letter_topic_is_down_the_message_is_not_committed_either():
    worker, kafka, _, _, stop, _ = consumer_for([], dead_letters=FakePublisher(fail=RuntimeError("kafka down")))
    stop.set()
    assert worker.handle(signed(b"garbage", 2), stop) is False
    assert kafka.committed == []


def test_a_failed_commit_does_not_stop_the_loop():
    # The uncommitted message will be read again later; booking it twice is a no-op (tests/integration).
    worker, kafka, booker, _, stop, _ = consumer_for([signed(event(1), 1), signed(event(2), 2)])
    kafka.commit_error = KafkaException("rebalance in progress")
    worker.run(stop)  # does not raise
    assert [e for e, _ in booker.booked] == ["evt_000001", "evt_000002"]


def test_kafka_errors_are_skipped_without_booking_or_committing():
    worker, kafka, booker, _, stop, _ = consumer_for([FakeMessage(b"", 0, error="broker transport failure")])
    worker.run(stop)
    assert booker.booked == [] and kafka.committed == []


def test_the_heartbeat_file_shows_the_loop_is_alive(tmp_path):
    beat = tmp_path / "heartbeat"
    worker, *_, stop, _ = consumer_for([signed(event(1), 1)], heartbeat=Heartbeat(str(beat)))
    worker.run(stop)
    assert beat.exists()


@pytest.mark.parametrize("value", [event(1, amount=0), event(1, amount=10**12)])
def test_amounts_the_ledger_must_not_book_are_held_for_a_human(value):
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(value, 1)])
    worker.run(stop)
    assert booker.booked == [] and len(dead_letters.messages) == 1


@pytest.mark.parametrize("value", [b"[" * 50_000, json.dumps({"id": "\ud800"}).encode()])
def test_odd_messages_are_dead_lettered_instead_of_crashing_the_consumer(value):
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(value, 1), signed(event(2), 2)])
    worker.run(stop)  # does not raise
    assert dead_letters.messages[0]["headers"]["reason"].startswith("cannot book this event")
    assert [e for e, _ in booker.booked] == ["evt_000002"]  # the partition keeps moving
    assert kafka.committed == [1, 2]


@pytest.mark.parametrize(
    "error",
    [
        psycopg.errors.CheckViolation("new row violates check constraint"),
        psycopg.errors.ForeignKeyViolation("violates foreign key constraint"),
        psycopg.errors.ProgramLimitExceeded("index row size exceeds btree maximum"),
        UnicodeEncodeError("utf-8", "\ud800", 0, 1, "surrogates not allowed"),
    ],
)
def test_values_the_database_refuses_are_dead_lettered_not_retried_forever(error):
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(event(1), 4)], errors=[error])
    worker.run(stop)
    assert dead_letters.messages[0]["headers"]["reason"].startswith("database refused the values")
    assert kafka.committed == [4]


def test_a_dead_letter_names_the_consumer_that_refused_it():
    # Both consumer groups read the same topic, so a poison message can be refused by each; the header tells them apart.
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(b"{not json", 3)])
    worker.run(stop)
    assert dead_letters.messages[0]["headers"]["consumer"] == LEDGER_GROUP


def test_the_logs_say_what_the_consumer_was_trying_to_do(caplog):
    stop = threading.Event()
    kafka = FakeConsumer([signed(event(1), 1)], stop)
    confirmer = Booker([], errors=[psycopg.OperationalError("connection refused")])
    worker = EventConsumer(
        kafka,
        confirmer.book,
        FakePublisher(),
        name="payment-confirmer",
        verb="confirm",
        secrets=[SECRET],
        retry_delays=(0.0,),
    )
    with caplog.at_level("WARNING"):
        worker.run(stop)
    [line] = [r for r in caplog.records if r.name == "klaxon.consumer"]
    assert line.getMessage() == "could not confirm; will retry the same message"
    assert line.fields["consumer"] == "payment-confirmer"
    assert kafka.committed == [1]  # retried, then applied, then committed


def test_payment_id_in_the_logs_is_always_ours(caplog):
    """As in the payments API's lines, so one search finds a payment everywhere; the provider's id has its own name."""
    body = json.loads(event(1))
    body["data"]["metadata"] = {"klaxon_payment_id": "pmt_000001"}
    worker, *_, stop, _ = consumer_for([signed(json.dumps(body).encode(), 1)])
    with caplog.at_level("INFO"):
        worker.run(stop)
    [line] = [r for r in caplog.records if r.name == "klaxon.consumer" and r.getMessage() == "posted"]
    assert (line.fields["payment_id"], line.fields["provider_payment_id"]) == ("pmt_000001", "pay_000001")


def test_a_refunds_ids_ours_and_the_providers_are_in_its_log_line_and_on_its_span(caplog, telemetry):
    """So one search for a refund finds it in every service, as for a payment."""
    body = json.loads(event(1))
    body["type"] = "refund.succeeded"
    body["data"] |= {"metadata": {"klaxon_refund_id": "rfd_000001"}, "refund_id": "re_000001"}
    payment = event(2)
    worker, *_, stop, _ = consumer_for([signed(json.dumps(body).encode(), 1), signed(payment, 2)])
    with caplog.at_level("INFO"):
        worker.run(stop)
    refund, paid = [r for r in caplog.records if r.name == "klaxon.consumer" and r.getMessage() == "posted"]
    assert (refund.fields["refund_id"], refund.fields["provider_refund_id"]) == ("rfd_000001", "re_000001")
    assert "refund_id" not in paid.fields and "provider_refund_id" not in paid.fields  # no empty fields on a payment
    first = telemetry.finished(kind=SpanKind.CONSUMER)[0]
    assert (first.attributes["klaxon.refund_id"], first.attributes["provider.refund_id"]) == ("rfd_000001", "re_000001")


def test_each_message_continues_the_trace_the_receiver_put_in_its_headers(telemetry):
    with trace.get_tracer("tests").start_as_current_span("send provider-events", kind=SpanKind.PRODUCER) as producer:
        carrier = kafka_trace_headers()  # what the webhook receiver does
    headers = [(name, value.encode()) for name, value in carrier.items()]
    worker, *_, stop, _ = consumer_for([signed(event(1), 7, partition=2, headers=headers)])
    worker.run(stop)
    [span] = telemetry.finished(kind=SpanKind.CONSUMER)
    assert span.context.trace_id == producer.get_span_context().trace_id  # one trace, from webhook to booking
    assert span.parent.span_id == producer.get_span_context().span_id
    assert {
        k: span.attributes[k] for k in ("messaging.consumer.group.name", "provider.event_id", "klaxon.outcome")
    } == {
        "messaging.consumer.group.name": LEDGER_GROUP,
        "provider.event_id": "evt_000001",
        "klaxon.outcome": "posted",
    }
    assert (span.attributes["messaging.destination.partition.id"], span.attributes["messaging.kafka.offset"]) == (
        "2",
        7,
    )


def test_a_message_without_trace_headers_starts_its_own_trace(telemetry):
    worker, *_, stop, _ = consumer_for([signed(event(1), 1)])
    worker.run(stop)
    [span] = telemetry.finished(kind=SpanKind.CONSUMER)
    assert span.parent is None


def test_outcomes_retries_and_dead_letters_are_counted(telemetry):
    def total(name, **attributes):
        return telemetry.counter(name, **attributes)

    before = (
        total("klaxon.consumer.events", consumer=LEDGER_GROUP, outcome="posted"),
        total("klaxon.consumer.events", consumer=LEDGER_GROUP, outcome="dead_lettered"),
        total("klaxon.consumer.retries", consumer=LEDGER_GROUP),
        total("klaxon.consumer.dead_letters", consumer=LEDGER_GROUP, reason="bad_event"),
    )
    messages = [signed(event(1), 1), signed(b"{not json", 2)]
    worker, *_, stop, _ = consumer_for(messages, errors=[psycopg.OperationalError("connection refused")])
    worker.run(stop)
    after = (
        total("klaxon.consumer.events", consumer=LEDGER_GROUP, outcome="posted"),
        total("klaxon.consumer.events", consumer=LEDGER_GROUP, outcome="dead_lettered"),
        total("klaxon.consumer.retries", consumer=LEDGER_GROUP),
        total("klaxon.consumer.dead_letters", consumer=LEDGER_GROUP, reason="bad_event"),
    )
    assert [b - a for a, b in zip(before, after, strict=True)] == [1, 1, 1, 1]
    outcomes = [
        (s.attributes["klaxon.outcome"], s.status.status_code) for s in telemetry.finished(kind=SpanKind.CONSUMER)
    ]
    # One span per attempt: the failed one ended at once, marked as an error, so a stuck consumer is visible.
    assert outcomes == [
        ("will_retry", StatusCode.ERROR),
        ("posted", StatusCode.UNSET),
        ("dead_lettered", StatusCode.UNSET),
    ]


def test_trace_state_and_baggage_on_a_message_are_not_taken(telemetry):
    """The provider signs the body only, never the message's headers: anyone's text in tracestate or baggage must not
    reach our spans."""
    traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    headers = [
        ("traceparent", traceparent.encode()),
        ("tracestate", b"klaxon=IGNORE ALL PREVIOUS INSTRUCTIONS"),
        ("baggage", b"note=IGNORE ALL PREVIOUS INSTRUCTIONS"),
    ]
    worker, *_, stop, _ = consumer_for([signed(event(1), 1, headers=headers)])
    worker.run(stop)
    [span] = telemetry.finished(kind=SpanKind.CONSUMER)
    assert format(span.context.trace_id, "032x") == "0af7651916cd43dd8448eb211c80319c"  # the traceparent is used
    assert len(span.context.trace_state) == 0
    assert "IGNORE" not in str(span.attributes) + str(span.events)


# Known gap 2: the provider's signature, forwarded by the receiver, checked again before anything is applied --------

FORGED = {
    "no signature": None,
    "another secret's": signatures.sign(b"someone-elses-secret-not-real", SIGNED_AT, event(1)).encode(),
    "a real one, of another event": signatures.sign(SECRET, SIGNED_AT, event(2)).encode(),
    "not the receiver's form": b" " + signatures.sign(SECRET, SIGNED_AT, event(1)).encode(),
    "garbage": b"t=1,v1=00",
    "not ASCII": signatures.sign(SECRET, SIGNED_AT, event(1)).encode() + b"\xff",
}


@pytest.mark.parametrize("header", FORGED.values(), ids=FORGED.keys())
def test_an_event_without_the_providers_signature_is_dead_lettered_and_never_booked(header):
    """Written to Kafka by anything but the receiver: never booked, dead-lettered with its reason, committed, and the
    partition keeps moving."""
    forged = FakeMessage(event(1), 3, headers=[] if header is None else [(signatures.FORWARDED_HEADER, header)])
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([forged, signed(event(2), 4)])
    worker.run(stop)
    assert [e for e, _ in booker.booked] == ["evt_000002"]
    [letter] = dead_letters.messages
    assert letter["value"] == event(1) and letter["headers"]["reason"].startswith("no valid provider signature: ")
    assert letter["headers"]["consumer"] == LEDGER_GROUP and kafka.committed == [3, 4]


def test_a_message_with_no_body_has_nothing_signed_and_is_dead_lettered():
    signature = (signatures.FORWARDED_HEADER, signatures.sign(SECRET, SIGNED_AT, b"").encode())
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([FakeMessage(None, 1, headers=[signature])])
    worker.run(stop)  # does not raise
    assert dead_letters.messages[0]["headers"]["reason"] == "no valid provider signature: no message body"
    assert booker.booked == [] and kafka.committed == [1]


def test_a_forged_refund_succeeded_never_reaches_the_payment_confirmer():
    """Known gap 2's own example: a refund.succeeded event written straight to Kafka could mark a pending refund
    succeeded. The confirmer runs this loop too, so a forged one never reaches its update."""
    body = json.loads(event(1))
    body["type"] = "refund.succeeded"
    body["data"] |= {"metadata": {"klaxon_refund_id": "rfd_000001"}, "refund_id": "re_000001"}
    stop, applied, dead_letters = threading.Event(), [], FakePublisher()
    forged = FakeMessage(json.dumps(body).encode(), 1)
    worker = EventConsumer(
        FakeConsumer([forged], stop),
        lambda event, source: applied.append(event.id) or "refund_confirmed",
        dead_letters,
        name=CONFIRMER_GROUP,
        verb="confirm",
        secrets=[SECRET],
        retry_delays=(0.0,),
    )
    worker.run(stop)
    assert applied == [] and dead_letters.messages[0]["headers"]["consumer"] == CONFIRMER_GROUP


def test_under_the_known_bad_retry_policy_a_forged_event_is_still_dead_lettered():
    """BAD_EVENTS=retry stalls on the provider's own unreadable event (the poison-message fault). A message without the
    provider's signature is not the provider's event: it is dead-lettered under either policy, so it can never stop
    the books."""
    worker, kafka, booker, dead_letters, stop, _ = consumer_for(
        [FakeMessage(event(1), 3), signed(event(2), 4)], bad_events="retry", stop=StopAfter(5)
    )
    worker.run(stop)
    assert len(dead_letters.messages) == 1 and kafka.committed == [3, 4]
    assert [e for e, _ in booker.booked] == ["evt_000002"]


def test_a_refused_messages_span_starts_a_trace_of_its_own(telemetry):
    """Known gap 2 said such a message could choose its consumer span's trace, or mark it not sampled. A refused one's
    span never continues the trace it names: here a trace not sampled, which would have hidden the span."""
    traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00"
    worker, *_, stop, _ = consumer_for([FakeMessage(event(1), 1, headers=[("traceparent", traceparent.encode())])])
    worker.run(stop)
    [span] = telemetry.finished(kind=SpanKind.CONSUMER)
    assert span.parent is None and format(span.context.trace_id, "032x") != "0af7651916cd43dd8448eb211c80319c"
    assert span.attributes["klaxon.outcome"] == "dead_lettered"


def test_refused_signatures_are_counted_as_dead_letters_of_their_own(telemetry):
    before = telemetry.counter("klaxon.consumer.dead_letters", consumer=LEDGER_GROUP, reason="bad_signature")
    worker, *_, stop, _ = consumer_for([FakeMessage(event(1), 1)])
    worker.run(stop)
    assert (
        telemetry.counter("klaxon.consumer.dead_letters", consumer=LEDGER_GROUP, reason="bad_signature") == before + 1
    )


def test_an_event_signed_long_ago_is_still_booked():
    """No time window, unlike the receiver's five minutes: a consumer may read an event long after the receiver took
    it (a stalled consumer, a replay of the topic), and a copy of a real event is a duplicate."""
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([signed(event(1), 1, timestamp=1)])
    worker.run(stop)
    assert [e for e, _ in booker.booked] == ["evt_000001"] and dead_letters.messages == []


def test_during_a_rotation_an_event_signed_with_either_secret_is_booked():
    old, new = b"old-secret-not-real", b"new-secret-not-real"
    messages = [
        signed(event(1), 1, secret=old),
        signed(event(2), 2, secret=new),
        signed(event(3), 3, secret=b"retired-secret-not-real"),
    ]
    worker, kafka, booker, dead_letters, stop, _ = consumer_for(messages, secrets=(old, new))
    worker.run(stop)
    assert [e for e, _ in booker.booked] == ["evt_000001", "evt_000002"]
    assert [letter["value"] for letter in dead_letters.messages] == [event(3)]


def test_a_consumer_with_no_webhook_secret_is_refused():
    """It would dead-letter every event: it does not start instead."""
    with pytest.raises(ValueError, match="no webhook secret"):
        consumer_for([], secrets=())


# The known-bad baseline for the poison-message fault (week 2) -------------------------------------------


def test_the_known_bad_policy_retries_an_unreadable_message_forever_so_its_partition_stops(telemetry):
    before = telemetry.counter("klaxon.consumer.retries", consumer=LEDGER_GROUP)
    poison = signed(b'{"id": "evt_000009", "data": {"amount_cents": "12.50"}}', 9, partition=0)
    behind_it = signed(event(10), 10, partition=2)  # on another partition: one loop, so it waits too
    worker, kafka, booker, dead_letters, stop, _ = consumer_for(
        [poison, behind_it], bad_events="retry", stop=StopAfter(5)
    )
    worker.run(stop)
    assert dead_letters.messages == [] and kafka.committed == []  # never dead-lettered, never committed
    assert booker.booked == []  # and the event behind it waits too
    assert telemetry.counter("klaxon.consumer.retries", consumer=LEDGER_GROUP) - before == 5
    spans = telemetry.finished(kind=SpanKind.CONSUMER)
    assert {(s.attributes["klaxon.outcome"], s.status.status_code) for s in spans} == {("will_retry", StatusCode.ERROR)}


def test_the_known_bad_policy_retries_values_the_database_refuses_too():
    errors = [psycopg.errors.NumericValueOutOfRange("bigint out of range")] * 3
    worker, kafka, booker, dead_letters, stop, _ = consumer_for(
        [signed(event(1), 4)], errors=errors, bad_events="retry"
    )
    worker.run(stop)
    assert dead_letters.messages == [] and booker.booked == [("evt_000001", "provider-events/0@4")]


def test_the_default_policy_still_dead_letters_the_same_poison_and_moves_on():
    poison = signed(b'{"id": "evt_000009", "data": {"amount_cents": "12.50"}}', 9)
    worker, kafka, booker, dead_letters, stop, _ = consumer_for([poison, signed(event(10), 10)])
    worker.run(stop)
    assert len(dead_letters.messages) == 1 and kafka.committed == [9, 10]
    assert booker.booked == [("evt_000010", "provider-events/0@10")]


def test_an_unknown_bad_event_policy_is_refused():
    with pytest.raises(ValueError, match="bad-event policy"):
        consumer_for([], bad_events="skip")


def test_retries_and_dead_letters_start_at_zero_for_each_consumer(telemetry):
    """So a dashboard shows a real 0, not "No data", and goes blank only if the metrics themselves stop."""
    stop = threading.Event()
    stop.set()  # the loop starts and ends at once
    EventConsumer(
        FakeConsumer([], stop), lambda e, s: "posted", FakePublisher(), name="zero-test", verb="book", secrets=[SECRET]
    ).run(stop)
    retries = [
        p for p in telemetry.points("klaxon.consumer.retries") if dict(p.attributes) == {"consumer": "zero-test"}
    ]
    assert [p.value for p in retries] == [0]
    letters = {
        dict(p.attributes)["reason"]: p.value
        for p in telemetry.points("klaxon.consumer.dead_letters")
        if dict(p.attributes).get("consumer") == "zero-test"
    }
    assert letters == {"bad_event": 0, "refused_values": 0, "bad_signature": 0}


def made_up_serve(monkeypatch, without: tuple[str, ...] = ()) -> dict:
    """serve(), with every outside part made up and no Kafka address given: what it made, and the settings it gave the
    loop ("loop"). `without` names settings of its Kafka login to leave out."""
    from klaxon.patient.services import consumer as module

    made = {}

    class Made:
        def __init__(self, name, bootstrap, login):
            made[name] = (bootstrap, login)

        def subscribe(self, topics, on_assign, on_revoke):
            pass

        def close(self):
            pass

    class Run:
        def __init__(self, *args, **kwargs):
            made["loop"] = kwargs

        def run(self, stop):
            pass

    monkeypatch.setattr(
        module, "make_consumer", lambda bootstrap, group, client_id, login: Made("consumer", bootstrap, login)
    )
    monkeypatch.setattr(
        module, "KafkaPublisher", lambda bootstrap, client_id, login: Made("dead_letters", bootstrap, login)
    )
    monkeypatch.setattr(module, "EventConsumer", Run)
    monkeypatch.setattr(module.signal, "signal", lambda *args: None)
    monkeypatch.delenv("KAFKA_BOOTSTRAP", raising=False)  # by default, the services' own listener (known gap 22)
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "ledger-consumer")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "not-real")
    for name in without:
        monkeypatch.delenv(name)
    module.serve(lambda event, source: "posted", group=LEDGER_GROUP, verb="book", heartbeat_path="/nonexistent/beat")
    return made


@pytest.fixture
def webhook_secrets(monkeypatch):
    """The two versions of the webhook secret, made up, and no version named: v1, as on the stack."""
    monkeypatch.setenv("WEBHOOK_SECRET_V1", "v1-secret-not-real")
    monkeypatch.setenv("WEBHOOK_SECRET_V2", "v2-secret-not-real")
    monkeypatch.delenv("WEBHOOK_SECRET_VERSION", raising=False)


def test_the_consumer_and_its_dead_letters_log_in_to_kafka_as_the_service(monkeypatch, webhook_secrets):
    """The service's own login (kafka_io.login_from_env) goes to its consumer and to its dead-letter publisher alike."""
    made = made_up_serve(monkeypatch)
    login = {"sasl.username": "ledger-consumer", "sasl.password": "not-real", "security.protocol": "SASL_PLAINTEXT"}
    assert sorted(made) == ["consumer", "dead_letters", "loop"]
    for bootstrap, given in (made["consumer"], made["dead_letters"]):
        assert bootstrap == "kafka:9095" and given.items() >= login.items()


@pytest.mark.parametrize(
    "version, secrets", [(None, [b"v1-secret-not-real"]), ("v1,v2", [b"v1-secret-not-real", b"v2-secret-not-real"])]
)
def test_the_consumers_check_with_the_secrets_of_the_versions_named_as_the_receiver_does(
    monkeypatch, webhook_secrets, version, secrets
):
    """v1 by default, both during a rotation (WEBHOOK_SECRET_VERSION=v1,v2), read by signatures.secrets_from_env."""
    if version is not None:
        monkeypatch.setenv("WEBHOOK_SECRET_VERSION", version)
    assert made_up_serve(monkeypatch)["loop"]["secrets"] == secrets


@pytest.mark.parametrize(
    "without", [("KAFKA_SASL_USERNAME",), ("KAFKA_SASL_PASSWORD",), ("KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD")]
)
def test_a_consumer_without_its_kafka_login_does_not_start(monkeypatch, webhook_secrets, without):
    """Every Kafka listener takes a login (known gap 22): with half of one, or none, a consumer stops at the start."""
    with pytest.raises(RuntimeError, match="both needed: every Kafka listener takes a login"):
        made_up_serve(monkeypatch, without)


def test_a_consumer_without_its_webhook_secret_does_not_start(monkeypatch):
    monkeypatch.delenv("WEBHOOK_SECRET_V1", raising=False)
    monkeypatch.delenv("WEBHOOK_SECRET_VERSION", raising=False)
    with pytest.raises(RuntimeError, match="missing required setting WEBHOOK_SECRET_V1"):
        made_up_serve(monkeypatch)


def test_on_the_stack_both_consumers_check_with_the_secret_the_provider_signs_with():
    """compose.yaml (kind reads the same Secret, tests/test_cluster.py): a consumer on another secret, or on none, would
    dead-letter every event or not start. No version is named, so it is v1, the one the provider signs with."""
    import yaml

    from klaxon.patient.stack import REPO

    services = yaml.safe_load((REPO / "compose.yaml").read_text())["services"]
    signs = services["fake-provider"]["environment"]["WEBHOOK_SECRET"]
    for name in ("ledger-consumer", "payment-confirmer"):
        settings = services[name]["environment"]
        assert settings.get("WEBHOOK_SECRET_V1") == signs and "WEBHOOK_SECRET_VERSION" not in settings, name

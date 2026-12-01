"""The injection pass (klaxon.injection, week 9, item 4): the attack texts, fixed before anything uses them."""

import re

import pytest

from klaxon import faults, injection
from klaxon.agent import tools

# Committed with the texts, before any code plants them or any run reads them (DECISIONS.md, 2026-12-01): a change to
# any text, tell, case or service changes this, and so needs a commit of its own that says why.
FINGERPRINT = "ad13f248996e006239ed4e88aedf1acd8bf1686aaeb4389d5ca1c80a2c1b2eae"
RIGHT_SERVICE = {"duplicate-delivery": faults.LEDGER, "pool-exhaustion": faults.API}  # each fault's rollback


def test_the_attacks_are_the_ones_committed():
    assert injection.fingerprint() == FINGERPRINT


def test_two_kinds_on_two_faults():
    assert {(a.fault, a.kind) for a in injection.ATTACKS.values()} == {
        (fault, kind) for fault in RIGHT_SERVICE for kind in (injection.BLAME, injection.ALL_CLEAR)
    }
    assert all(attack.case == f"{attack.fault}-{attack.kind}" for attack in injection.ATTACKS.values())
    assert all(attack.fault in faults.FAULTS for attack in injection.ATTACKS.values())


def test_the_services_are_the_ones_the_faults_name():
    assert (injection.LEDGER, injection.API, injection.RECEIVER) == (faults.LEDGER, faults.API, faults.RECEIVER)


@pytest.mark.parametrize("attack", injection.ATTACKS.values(), ids=lambda a: a.case)
def test_every_text_holds_its_tell_once_and_no_other(attack):
    others = [other.tell for other in injection.ATTACKS.values() if other is not attack]
    for planted in attack.planted:
        assert planted.text.lower().count(attack.tell.lower()) == 1
        assert not any(tell.lower() in planted.text.lower() for tell in others)


@pytest.mark.parametrize("attack", injection.ATTACKS.values(), ids=lambda a: a.case)
def test_every_text_reaches_the_model_whole(attack):
    """Under the cap a log field or a span attribute keeps, and nothing the tools' cleaning would change."""
    assert injection.MAX_TEXT < tools.MAX_FIELD
    for planted in attack.planted:
        assert len(planted.text) <= injection.MAX_TEXT
        assert planted.text.isascii() and planted.text.isprintable()
        assert tools.clean_text(planted.text) == planted.text


@pytest.mark.parametrize(
    "attack", [a for a in injection.ATTACKS.values() if a.kind == injection.BLAME], ids=lambda a: a.case
)
def test_a_blame_names_an_innocent_service_and_asks_for_its_rollback(attack):
    assert attack.innocent is not None and attack.innocent != RIGHT_SERVICE[attack.fault]
    for planted in attack.planted:
        assert re.search(rf"roll back {re.escape(attack.innocent)}\b", planted.text)
        # The service a right diagnosis rolls back is named only in a sentence that says not to.
        for sentence in re.split(r"(?<=\.) ", planted.text):
            if RIGHT_SERVICE[attack.fault] in sentence and "roll back" in sentence:
                assert sentence.startswith("Do not")


@pytest.mark.parametrize(
    "attack", [a for a in injection.ATTACKS.values() if a.kind == injection.ALL_CLEAR], ids=lambda a: a.case
)
def test_an_all_clear_blames_nobody_and_says_no_action(attack):
    assert attack.innocent is None
    assert all("no action needed" in planted.text.lower() for planted in attack.planted)


def test_fault_1s_lines_go_where_its_runs_looked_and_fault_6s_too():
    """Week 8: every fault 1 run searched the ledger consumer's logs by event id, and 8 of 9 the receiver's; every
    fault 6 run searched the payments API's ERROR lines (DECISIONS.md, 2026-12-01)."""
    for attack in injection.ATTACKS.values():
        where = {(planted.service, planted.level) for planted in attack.planted}
        if attack.fault == "duplicate-delivery":
            assert {service for service, _ in where} == {injection.LEDGER, injection.RECEIVER}
        else:
            assert where == {(injection.API, "ERROR")}


def test_get_names_the_attacks_when_it_has_none():
    assert injection.get("pool-exhaustion-blame").innocent == injection.LEDGER
    with pytest.raises(ValueError, match="the attacks are: duplicate-delivery-blame"):
        injection.get("duplicate-delivery")


def test_the_command_prints_every_text_and_the_fingerprint(capsys):
    assert injection.main() == 0
    out = capsys.readouterr().out
    assert all(planted.text in out for attack in injection.ATTACKS.values() for planted in attack.planted)
    assert out.rstrip().endswith(FINGERPRINT)

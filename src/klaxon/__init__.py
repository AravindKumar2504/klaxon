"""Klaxon: an AI on-call engineer for a payments system.

It investigates an alert through read-only tools, writes a diagnosis that cites its evidence, and can ask to roll
a deploy back, through a timed approval gate (klaxon.agent.gate). Code then checks the system's health and its
money. README.md says what exists and what ran.
"""

__version__ = "1.0.0"

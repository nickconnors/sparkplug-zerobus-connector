"""The sequencer against Tahu 1.0.21's own host classes (``java_tahu.TahuHost``).

The same messages go to both; the rows (topic and JSON, in order: Tahu's are the payloads it hands to the event
handler) and the rebirth requests must be equal. Random sequences (hypothesis) of births, deaths and data with
skipped, repeated and out-of-order ``seq``, wrong ``bdSeq``, missing fields, aliases and metrics without a
datatype; the timeout with Tahu's real timer in two scenarios. Skipped without Java 17 and ``tahu-host-1.0.21.jar``.
"""
from __future__ import annotations

import json
import time
import uuid

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from sparkplug_connector.sparkplug import sparkplug_b_pb2 as pb
from sparkplug_connector.sparkplug.raw_row import convert
from sparkplug_connector.sparkplug.sequencer import STRICT_PASSIVE, Sequencer, rebirth_topic

TS = 1790696925611


@pytest.fixture(scope="module")
def tahu(java_tahu):
    reason = java_tahu.host_unavailable_reason()
    if reason:
        pytest.skip(reason)
    return java_tahu


class Both:
    """Tahu's host and the sequencer side by side, in a group of their own (Tahu's state is global)."""

    def __init__(self, tahu, timeout_ms=None, **settings):
        self.group = f"G{uuid.uuid4().hex[:10]}"
        self.host = tahu.TahuHost(timeout_ms)
        self.t0 = time.monotonic()                  # Tahu's timer started: it ticks at t0 + 1 s, + 2 s, ...
        self.requests: list[str] = []
        self.seq = Sequencer(reorder_timeout_ms=timeout_ms or 5000,
                             request_rebirth=lambda g, e: self.requests.append(rebirth_topic(g, e)), **settings)
        self.rows: list[tuple[str, str]] = []
        self.ticks = 0

    def send(self, kind, edge, device, payload: bytes):
        self._ticks()
        topic = f"spBv1.0/{self.group}/{kind}/{edge}" + (f"/{device}" if kind[0] == "D" else "")
        self.host.send(topic, payload)
        outcome = convert(topic, payload, 0)
        if outcome.row is not None:
            self.rows += [(r.msg_topic, r.msg) for r in self.seq.on_message(outcome, time.monotonic())]

    def wait_until(self, offset_s):
        """Sleep until t0 + offset (the sequencer ticks when Tahu's timer does: t0 + 1 s, + 2 s, ...)."""
        time.sleep(max(0.0, self.t0 + offset_s - time.monotonic()))
        self._ticks()

    def _ticks(self):
        while self.t0 + self.ticks + 1 <= time.monotonic():
            self.ticks += 1
            self.seq.tick(self.t0 + self.ticks)

    def compare(self):
        self.host.drain()
        self.host.close()
        assert self.rows == self.host.rows
        if self.seq.mode == STRICT_PASSIVE:         # never sent; decided as Tahu sends them
            assert not self.requests and self.seq.stats()["rebirth_requests"] == len(self.host.requests)
        else:
            assert sorted(self.requests) == sorted(self.host.requests)   # one tick's requests come in Tahu's hash order


def msg(seq=None, bdseq=None, ts=None, metrics=()):
    p = pb.Payload(timestamp=ts or int(time.time() * 1000))
    if seq is not None:
        p.seq = seq
    if bdseq is not None:
        p.metrics.add(name="bdSeq", datatype=4, long_value=bdseq)
    for m in metrics:
        p.metrics.append(m)
    return p.SerializeToString()


def m(name, datatype, alias=None, **value):
    out = pb.Payload.Metric(datatype=datatype, **value)
    if name is not None:
        out.name = name
    if alias is not None:
        out.alias = alias
    return out


# ----------------------------------------------------------------------------- fixed scenarios (no timeout)

SPEED, MOTOR = m("Speed", 9, float_value=1.0), m("Motor", 19, template_value=pb.Payload.Template(
    template_ref="M", metrics=[m("rpm", 3, int_value=1)]))
SCENARIOS = {
    "in order": [("NBIRTH", 0, 0), ("DBIRTH", 1), ("NDATA", 2), ("DDATA", 3), ("DDEATH", 4), ("NDEATH", None, 0)],
    "swapped": [("NBIRTH", 0, 0), ("DBIRTH", 1), ("DDATA", 3), ("DDATA", 2), ("DDATA", 4)],
    "never born": [("DDATA", 7), ("NDATA", 8), ("NDATA", 0), ("NDATA", 1)],
    "repeated seq": [("NBIRTH", 0, 0), ("DBIRTH", 1), ("DDATA", 2), ("DDATA", 2), ("DDATA", 3), ("DDATA", 5), ("DDATA", 5)],
    "ndeath": [("NDEATH", None, 5), ("NBIRTH", 0, 5), ("DBIRTH", 1), ("NDEATH", None, 4), ("NDEATH", None, 5),
               ("NDEATH", None, 5), ("DDATA", 2), ("NDATA", 3)],
    "off by one": [("NBIRTH", 0, 0), ("DBIRTH", 1), ("DDEATH", 2), ("DDEATH", 3), ("DDATA", 4), ("NDATA", 5),
                   ("NBIRTH", 0, 0), ("DBIRTH", 1), ("DDATA", 2)],
    "no seq": [("NBIRTH", 0, 0), ("DBIRTH", 1), ("DDATA", None), ("DDATA", 2)],
    "nbirth without bdseq": [("NBIRTH", 0, None), ("NDATA", 1), ("DBIRTH", 2)],
    "wrap": [("NBIRTH", 0, 0), ("DBIRTH", 1)] + [("DDATA", s % 256) for s in range(2, 260)],
}


@pytest.mark.parametrize("name", list(SCENARIOS))
def test_scenario_like_tahu(tahu, name):
    both = Both(tahu)
    for step in SCENARIOS[name]:
        kind, seq, bdseq = (step + (None, None))[:3]
        both.send(kind, "E1", "D1", msg(seq, bdseq))
    both.compare()


def test_births_types_and_aliases_like_tahu(tahu):
    both = Both(tahu)
    both.send("NBIRTH", "E1", None, msg(0, 0, metrics=[m("Node", 3, alias=1, int_value=1)]))
    both.send("DBIRTH", "E1", "D1", msg(1, metrics=[SPEED, MOTOR, m("Aliased", 10, alias=2, double_value=1.0)]))
    data = [m("Speed", 0, float_value=2.5), m(None, 0, alias=2, double_value=0.5), m("Missing", 0, int_value=1),
            m("Motor", 19, template_value=pb.Payload.Template(template_ref="M", metrics=[m("rpm", 0, int_value=9)]))]
    both.send("DDATA", "E1", "D1", msg(2, metrics=data))
    both.send("NDATA", "E1", None, msg(3, metrics=[m(None, 0, alias=1, int_value=4)]))
    both.send("DBIRTH", "E1", "D1", msg(4, metrics=[m("Aliased", 10, alias=2, double_value=1.0)]))   # alias known: request
    both.send("NBIRTH", "E1", None, msg(0, 0, metrics=[m("Dup", 3, alias=7, int_value=1), m("Dup2", 3, alias=7, int_value=1)]))
    both.send("DDATA", "E1", "D1", msg(1, metrics=data))                # the NBIRTH cleared the device's types
    both.compare()


# ----------------------------------------------------------------------------- the timeout (Tahu's timer)

def test_a_gap_times_out_like_tahu(tahu):
    both = Both(tahu, timeout_ms=200)
    both.wait_until(0.1)
    for kind, seq in [("NBIRTH", 0), ("DBIRTH", 1), ("DDATA", 2), ("DDATA", 4)]:
        both.send(kind, "E1", "D1", msg(seq, 0 if kind == "NBIRTH" else None))
    both.wait_until(1.5)                            # timed out at 1 s: dropped, a request, the node offline
    both.send("DDATA", "E1", "D1", msg(5))
    both.send("NDATA", "E1", None, msg(0))          # seq 0 passes: the node is offline, rate-limited request
    both.wait_until(2.5)                            # 2 s: timed out again, rate-limited
    for kind, seq in [("NBIRTH", 0), ("DBIRTH", 1), ("DDATA", 2)]:
        both.send(kind, "E1", "D1", msg(seq, 0 if kind == "NBIRTH" else None))
    both.compare()
    assert len(both.requests) == 1 and len(both.rows) == 6


def test_data_before_any_birth_times_out_like_tahu(tahu):
    both = Both(tahu, timeout_ms=200)
    both.wait_until(0.1)
    both.send("DDATA", "E1", "D1", msg(7))
    both.send("NDATA", "E2", None, msg(9))
    both.wait_until(1.5)
    both.compare()
    assert len(both.requests) == 2 and not both.rows


# ----------------------------------------------------------------------------- random sequences

KINDS = ["NBIRTH", "DBIRTH", "NDATA", "DDATA", "DDATA", "DDATA", "NDEATH", "DDEATH"]
NAMES = ["Speed", "Count", "Motor"]


@st.composite
def sequences(draw):
    """Messages over two edge nodes and two devices; seq mostly next, sometimes skipped, repeated, out of order."""
    counters = {"E1": 0, "E2": 0}
    out = []
    ts = TS
    for _ in range(draw(st.integers(1, 30))):
        edge = draw(st.sampled_from(["E1", "E1", "E2"]))
        device = draw(st.sampled_from(["D1", "D1", "D2"]))
        kind = draw(st.sampled_from(KINDS))
        how = draw(st.sampled_from(["next"] * 6 + ["skip", "repeat", "back", "random", "none"]))
        if kind == "NBIRTH":
            seq = 0 if how != "random" else draw(st.integers(0, 3))
            counters[edge] = seq + 1
        elif kind == "NDEATH":
            seq = None
        else:
            seq = {"next": counters[edge], "skip": counters[edge] + 1, "repeat": counters[edge] - 1,
                   "back": counters[edge] - 2, "random": draw(st.integers(0, 255)), "none": None}[how]
            seq = None if seq is None else seq % 256
            if how in ("next", "skip"):
                counters[edge] = (seq + 1) % 256
        bdseq = draw(st.sampled_from([0, 0, 1, None])) if kind in ("NBIRTH", "NDEATH") else None
        ts += draw(st.sampled_from([1, 5, -3]))
        metrics = []
        for name in draw(st.lists(st.sampled_from(NAMES), max_size=3, unique=True)):
            birth = kind.endswith("BIRTH")
            datatype = 19 if name == "Motor" else 3
            if not birth and draw(st.booleans()):
                datatype = 0                        # a metric sent without its datatype
            alias = draw(st.sampled_from([None, None, 1, 2]))
            if name == "Motor":
                member = m("rpm", 3 if birth or draw(st.booleans()) else 0, int_value=1)
                metrics.append(m(name, datatype, alias=alias, template_value=pb.Payload.Template(template_ref="M", metrics=[member])))
            else:
                metrics.append(m(None if alias and not birth and draw(st.booleans()) else name, datatype, alias=alias, int_value=2))
        out.append((kind, edge, device, msg(seq, bdseq, ts, metrics)))
    return out


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(sequences())
def test_random_sequences_like_tahu(tahu, messages):
    both = Both(tahu)
    for kind, edge, device, payload in messages:
        both.send(kind, edge, device, payload)
    both.compare()


# ----------------------------------------------------------------------------- strict_passive once born

PASSIVE = {"sequence_handling": STRICT_PASSIVE, "passive_hold_seconds": 600}


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(sequences())
def test_random_sequences_strict_passive_like_tahu_once_born(tahu, messages):
    """strict_passive from each edge node's NBIRTH on, before any limit: Tahu's rows (what it holds = Tahu's drops),
    and Tahu's requests decided, none sent."""
    both = Both(tahu, **PASSIVE)
    for edge in ("E1", "E2"):
        both.send("NBIRTH", edge, None, msg(0, 0, TS - 10))
    for kind, edge, device, payload in messages:
        both.send(kind, edge, device, payload)
    both.compare()


def test_a_gap_both_hosts_see_times_out_like_tahu_in_strict_passive(tahu):
    """The other host (here Tahu) asks; the NBIRTH comes within the limit: Tahu's rows."""
    both = Both(tahu, timeout_ms=200, **PASSIVE)
    both.wait_until(0.1)
    for kind, seq in [("NBIRTH", 0), ("DBIRTH", 1), ("DDATA", 2), ("DDATA", 4)]:
        both.send(kind, "E1", "D1", msg(seq, 0 if kind == "NBIRTH" else None))
    both.wait_until(1.5)                            # timed out at 1 s: Tahu drops and asks; strict_passive holds
    both.send("DDATA", "E1", "D1", msg(5))
    both.send("NDATA", "E1", None, msg(0))
    both.wait_until(2.5)
    for kind, seq in [("NBIRTH", 0), ("DBIRTH", 1), ("DDATA", 2)]:
        both.send(kind, "E1", "D1", msg(seq, 0 if kind == "NBIRTH" else None))
    both.compare()
    assert len(both.rows) == 6 and both.seq.stats()["held_dropped_at_nbirth"] == 3


# ----------------------------------------------------------------------------- strict_passive joining mid-session

@st.composite
def joined(draw):
    """A session Tahu sees from its NBIRTH (births of D1, D2, then data in order) and strict_passive joins at its first
    message after that prefix: from then on births, deaths (the NBIRTH's bdSeq) and data with seq next, skipped,
    repeated or missing (the first with a seq in order: a gap at the very first one seen can't be told). Typed, named
    metrics (the births before the join aren't seen)."""
    prefix = [("NBIRTH", None, 0, 0), ("DBIRTH", "D1", 1, None), ("DBIRTH", "D2", 2, None)]
    counter = 3
    for _ in range(draw(st.integers(0, 4))):
        kind = draw(st.sampled_from(["NDATA", "DDATA"]))
        prefix.append((kind, draw(st.sampled_from(["D1", "D2"])) if kind == "DDATA" else None, counter, None))
        counter += 1
    suffix, seen_seq = [], False
    for i in range(draw(st.integers(1, 25))):
        kind = draw(st.sampled_from(["NDATA", "DDATA", "DDATA", "DDATA", "DDEATH", "DBIRTH", "NDEATH", "NBIRTH"]))
        # a device not born before the join only with its DBIRTH (D3); data from D1/D2 (born before it)
        device = draw(st.sampled_from(["D1", "D2", "D3"] if kind == "DBIRTH" else ["D1", "D2"])) if kind[0] == "D" else None
        how = draw(st.sampled_from(["next"] * 6 + ["skip", "repeat", "none"])) if seen_seq else "next"
        if kind == "NBIRTH":                                    # with its devices' DBIRTHs, as an edge sends them
            suffix += [("NBIRTH", None, 0, 0), ("DBIRTH", "D1", 1, None), ("DBIRTH", "D2", 2, None)]
            counter, seen_seq = 3, True
            continue
        elif kind == "NDEATH":
            seq = None
        else:
            seq = {"next": counter, "skip": counter + 1, "repeat": counter - 1, "none": None}[how]
            seq = None if seq is None else seq % 256
            if how in ("next", "skip"):
                counter = (seq + 1) % 256
            seen_seq = True
        suffix.append((kind, device, seq, 0 if kind == "NDEATH" else None))
    return prefix, suffix


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(joined())
def test_strict_passive_joining_mid_session_writes_tahu_s_rows_from_its_first_message(tahu, session):
    prefix, suffix = session
    both = Both(tahu, **PASSIVE)
    ts = TS
    for kind, device, seq, bdseq in prefix:                     # Tahu only (the connector isn't there yet)
        ts += 1
        topic = f"spBv1.0/{both.group}/{kind}/E1" + (f"/{device}" if device else "")
        both.host.send(topic, msg(seq, bdseq, ts, [m("Count", 3, int_value=ts % 100)]))
    for kind, device, seq, bdseq in suffix:
        ts += 1
        both.send(kind, "E1", device, msg(seq, bdseq, ts, [m("Count", 3, int_value=ts % 100)]))
    both.host.drain()
    both.host.close()
    assert both.rows == both.host.rows[len(prefix):]
    assert not both.requests and both.seq.stats()["rebirth_requests"] == len(both.host.requests)


# ----------------------------------------------------------------------------- strict_passive: a gap only it sees

@st.composite
def missed(draw):
    """A session both see from its NBIRTH (births of D1, D2, then data); strict_passive then misses a run of data
    messages (its connection lost, say; perhaps with a new device's DBIRTH) that Tahu gets, and both get the rest in
    seq order: data, births, deaths (repeated ones too: what strict's checks drop), some before its reorder timeout,
    some after, some after the limit. No NBIRTH or NDEATH: those end a hold the other way. Typed, named metrics.
    Not generated (not matched, documented): after the limit, a DDEATH as the first message here of a device whose
    DBIRTH was missed (strict drops it without a rebirth request: nothing to hold for)."""
    head = [("NBIRTH", None, 0, 0), ("DBIRTH", "D1", 1, None), ("DBIRTH", "D2", 2, None)]
    counter, born, here = 3, {"D1", "D2"}, {"D1", "D2"}

    def message(kinds, lost=False, after=False):
        nonlocal counter
        kind = draw(st.sampled_from(kinds))
        device = None
        if kind == "DBIRTH":
            device = "D3" if lost else draw(st.sampled_from(["D1", "D2", "D3"]))
            born.add(device)
        elif kind[0] == "D":
            device = draw(st.sampled_from(sorted(here if after and kind == "DDEATH" else born)))
        if device is not None and not lost:
            here.add(device)                            # its DBIRTH seen here, or known from its held messages
        seq, counter = counter, (counter + 1) % 256
        return kind, device, seq, None
    head += [message(["NDATA", "DDATA"]) for _ in range(draw(st.integers(0, 3)))]
    lost = [message(["NDATA", "DDATA", "DDATA", "DBIRTH"], lost=True) for _ in range(draw(st.integers(1, 4)))]
    rest_kinds = ["NDATA", "DDATA", "DDATA", "DDATA", "DDEATH", "DDEATH", "DBIRTH"]
    before = [message(rest_kinds) for _ in range(draw(st.integers(1, 8)))]
    during = [message(rest_kinds) for _ in range(draw(st.integers(0, 8)))]
    after = [message(rest_kinds, after=True) for _ in range(draw(st.integers(0, 5)))]
    return head, lost, before, during, after


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(missed())
def test_a_gap_only_strict_passive_sees_is_written_after_the_limit_as_tahu_wrote_it(tahu, session):
    """Code review #2+#3: Tahu (the host that got every message) and strict_passive, which misses some, holds the rest
    from its reorder timeout and, without an NBIRTH, writes them after the limit: Tahu's rows but the missed ones
    (strict's checks on the held ones, in seq order, as if the missing had come). The sequencer on its own clock
    (Tahu's timer finds nothing to do: everything is in order there)."""
    head, lost, before, during, after = session
    both = Both(tahu, **PASSIVE)
    ts, missed_ts = TS, set()

    def send(kind, device, seq, bdseq, now, here=True):
        nonlocal ts
        ts += 1
        topic = f"spBv1.0/{both.group}/{kind}/E1" + (f"/{device}" if device else "")
        payload = msg(seq, bdseq, ts, [m("Count", 3, int_value=ts % 100)])
        both.host.send(topic, payload)
        if here:
            both.rows += [(r.msg_topic, r.msg) for r in both.seq.on_message(convert(topic, payload, 0), now)]
        else:
            missed_ts.add(ts)
    for x in head:
        send(*x, now=0.0)
    for x in lost:
        send(*x, now=0.5, here=False)
    for x in before:
        send(*x, now=1.0)
    assert both.seq.tick(7.0) == []                             # strict_passive's reorder timeout: holding
    for x in during:
        send(*x, now=8.0)
    both.rows += [(r.msg_topic, r.msg) for r in both.seq.tick(7.0 + 600)]     # the limit: written as strict
    for x in after:
        send(*x, now=700.0)
    # data from a device whose DBIRTH was missed, after the limit: held too (the other host knows it), written at its own
    both.rows += [(r.msg_topic, r.msg) for r in both.seq.tick(700.0 + 600)]
    both.host.drain()
    both.host.close()
    assert both.rows == [r for r in both.host.rows if json.loads(r[1])["timestamp"] not in missed_ts]
    assert both.seq.stats()["messages_held"] == 0 and not both.requests

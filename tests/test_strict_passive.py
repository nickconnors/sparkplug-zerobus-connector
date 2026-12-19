"""``strict_passive``: strict without the connector's own rebirth requests (another host application asks for them).

Per edge node: **keeping** until its first NBIRTH since the start (every message gets its row: the other host knows the
node), then **strict**; where strict would drop and ask for a rebirth, **holding**: what strict drops is held until an
NBIRTH (dropped then, as strict: the other host saw the gap too and asked) or the limit (written: only this connector
saw it). Fake clock, as ``test_sequencer.py``; ``test_sequencer_vs_java_tahu.py`` checks the strict part against Tahu.
"""
from __future__ import annotations

import pytest

from sparkplug_connector.sparkplug import sequencer as sequencer_module
from sparkplug_connector.sparkplug import sparkplug_b_pb2 as pb
from sparkplug_connector.sparkplug.sequencer import STRICT_PASSIVE, Sequencer
from test_sequencer import DEV, EDGE, GROUP, Run, _label, born

T0 = 1_800_000_000.0                    # the host's UTC clock in these tests (seconds)


def passive(**settings):
    settings.setdefault("clock", lambda: T0)
    return Run(sequence_handling=STRICT_PASSIVE, **settings)


def state(r: Run, edge=EDGE):
    return next(n for n in r.s.edge_nodes() if n["edge_node_id"] == edge)


def gap(r: Run, at=0.0):
    """Born, then seq 3 missing (d4, d5 held from 0.6 s, the last in order d2 at 0.4 s): the timeout at 5.5 s."""
    born(r, at=at)
    r.send("DDATA", 2, at=at + 0.4, label="d2")
    r.send("DDATA", 4, at=at + 0.6, label="d4")
    r.send("DDATA", 5, at=at + 0.8, label="d5")


# ----------------------------------------------------------------------------- A: keeping until the first NBIRTH

def test_a_mid_session_start_keeps_every_message_until_the_first_nbirth_then_strict():
    r = passive()
    assert r.send("DDATA", 25, at=0.0, label="d25") == ["d25"]
    assert r.send("NDATA", 26, at=0.5, label="n26") == ["n26"]
    assert r.send("DDATA", 30, at=1.0, label="d30") == ["d30"]                   # a gap: still kept
    assert r.send("DBIRTH", 31, device="M200", at=1.5, label="dbirth") == ["dbirth"]   # a node unknown here: kept
    assert r.send("DDEATH", 32, device="M200", at=1.6) == ["DDEATH:seq32"]
    r.tick(20.0)
    assert not r.requests and state(r)["sequence_state"] == "keeping"
    s = r.s.stats()
    assert (s["rows_kept_before_nbirth"], s["rebirth_requests"], s["messages_dropped"], s["messages_held"]) == (5, 0, 0, 0)
    # from its NBIRTH on: strict
    assert r.send("NBIRTH", 0, bdseq=1, at=21.0, label="NBIRTH") == ["NBIRTH"]
    assert state(r)["sequence_state"] == "strict"
    assert r.send("DBIRTH", 1, at=21.1, label="DBIRTH") == ["DBIRTH"]
    assert r.send("DDATA", 3, at=21.2, label="d3") == []                         # seq 2 missing: held, as strict
    assert r.send("DDATA", 2, at=21.3, label="d2") == ["d2", "d3"]
    assert r.s.stats()["rows_kept_before_nbirth"] == 5


def test_keeping_drops_only_what_every_host_drops():
    r = passive()
    assert r.send("DDATA", None, at=0.0) == []                                    # no seq
    assert r.send("NDEATH", at=0.1) == []                                         # no bdSeq
    s = r.s.stats()
    assert (s["dropped_no_seq"], s["dropped_no_bdseq"], s["rows_kept_before_nbirth"]) == (1, 1, 0)


def test_an_ndeath_while_keeping_is_written_and_the_edge_node_is_known_offline():
    r = passive()
    r.send("DDATA", 10, at=0.0, label="d10")
    assert r.send("NDEATH", bdseq=3, at=1.0, label="death") == ["death"]
    n = state(r)
    assert (n["sequence_state"], n["online"], n["since"], n["changed_by"], n["bdseq"]) == ("strict", False, 1000, "NDEATH", 3)
    assert r.send("NDEATH", bdseq=3, at=1.5, label="again") == []                # offline already: as strict
    assert r.s.stats()["dropped_node_offline"] == 1
    # data before its NBIRTH (seq unknown after keeping: held for the reordering, then for the NBIRTH)
    assert r.send("DDATA", 11, at=2.0, label="late") == []
    r.tick(7.5)
    assert state(r)["sequence_state"] == "holding" and not r.requests
    assert r.send("NBIRTH", 0, bdseq=4, at=8.0, label="NBIRTH") == ["NBIRTH"]
    s = r.s.stats()
    assert (s["held_dropped_at_nbirth"], s["dropped_gap_timeout"]) == (1, 1)
    assert r.labels() == ["d10", "death", "NBIRTH"]


def test_edge_nodes_are_keeping_each_until_its_own_nbirth():
    r = passive()
    r.send("DDATA", 7, edge="Line B", at=0.0, label="b7")
    born(r, at=0.1)
    assert r.send("DDATA", 9, edge="Line B", at=0.2, label="b9") == ["b9"]
    assert {n["edge_node_id"]: n["sequence_state"] for n in r.s.edge_nodes()} == {"Line A": "strict", "Line B": "keeping"}


# ----------------------------------------------------------------------------- B and C: a gap both hosts see

def test_a_gap_both_hosts_see_drops_what_strict_drops():
    """The other host's NBIRTH after this connector's own timeout: the held ones dropped, rows = strict's."""
    strict, p = Run(), passive()
    for r in (strict, p):
        gap(r)
        r.tick(5.5)                                                               # strict drops d4, d5; p holds them
        r.send("DDATA", 6, at=5.6, label="d6")
        r.send("NBIRTH", 0, bdseq=0, at=6.0, label="NBIRTH'")                     # the other host's request answered
        r.send("DBIRTH", 1, at=6.1, label="DBIRTH'")
        r.send("DDATA", 2, at=6.2, label="d2'")
        r.tick(60.0)
    assert p.labels() == strict.labels() == ["NBIRTH", "DBIRTH", "d2", "NBIRTH'", "DBIRTH'", "d2'"]
    assert not p.requests and len(strict.requests) == 1
    ps, ss = p.s.stats(), strict.s.stats()
    for k in ("messages_dropped", "dropped_gap_timeout", "dropped_pruned_at_nbirth", "rebirth_requests"):
        assert ps[k] == ss[k], k
    assert (ps["held_dropped_at_nbirth"], ps["held_written_after_limit"], ps["holds_started"]) == (3, 0, 1)
    assert ps["rebirth_requests_blocked"] == 1 and state(p)["sequence_state"] == "strict"


def test_a_gap_both_hosts_see_with_the_nbirth_before_this_connectors_own_timeout():
    """The other host's timer ticks earlier (phases differ by up to 1 s): the NBIRTH prunes, as strict."""
    strict, p = Run(), passive()
    for r in (strict, p):
        gap(r)
        r.send("NBIRTH", 0, bdseq=0, at=5.2, label="NBIRTH'")
        r.send("DBIRTH", 1, at=5.3, label="DBIRTH'")
        r.tick(60.0)
    assert p.labels() == strict.labels() == ["NBIRTH", "DBIRTH", "d2", "NBIRTH'", "DBIRTH'"]
    assert p.s.stats()["holds_started"] == 0 and p.s.stats()["dropped_pruned_at_nbirth"] == 2


def test_data_after_an_ndeath_is_held_and_dropped_at_the_nbirth():
    strict, p = Run(), passive()
    for r in (strict, p):
        born(r, bdseq=1)
        r.send("NDEATH", bdseq=1, at=0.4, label="death")
        r.send("DDATA", 2, at=0.6, label="late")                                  # strict: dropped, a request
        r.send("NBIRTH", 0, bdseq=2, at=1.0, label="NBIRTH'")
    assert p.labels() == strict.labels() == ["NBIRTH", "DBIRTH", "death", "NBIRTH'"]
    assert p.s.stats()["held_dropped_at_nbirth"] == 1 and p.s.stats()["dropped_node_offline"] == 1
    assert not p.requests


# ----------------------------------------------------------------------------- C: a gap only this connector sees

def test_a_gap_only_this_connector_sees_is_held_and_written_after_the_limit():
    r = passive()
    gap(r)
    r.tick(5.5)                                                                   # holding from here
    assert r.labels() == ["NBIRTH", "DBIRTH", "d2"]
    assert (state(r)["sequence_state"], state(r)["holding_since"], state(r)["held"]) == ("holding", int(T0 * 1000), 2)
    for i, seq in enumerate(range(6, 10)):
        assert r.send("DDATA", seq, at=6.0 + i, label=f"d{seq}") == []
    assert r.s.stats()["messages_held"] == 6
    r.tick(35.0)
    assert r.labels() == ["NBIRTH", "DBIRTH", "d2"]                               # 29.5 s: not yet
    r.tick(35.5)                                                                  # 30 s: no NBIRTH came
    assert r.labels()[3:] == ["d4", "d5", "d6", "d7", "d8", "d9"]                 # in arrival order
    assert {row.inserted_at for row in r.rows[3:]} == {int(T0 * 1000)}            # stamped when written
    n = state(r)
    assert (n["sequence_state"], n["online"], n["changed_by"], n["held"]) == ("strict", True, "hold limit", 0)
    assert r.send("DDATA", 10, at=36.0, label="d10") == ["d10"]                   # strict from the last seq
    s = r.s.stats()
    assert (s["held_written_after_limit"], s["messages_dropped"], s["holds_started"], s["messages_held"]) == (6, 0, 1, 0)
    assert not r.requests
    # the next gap is handled as any other
    r.send("DDATA", 12, at=37.0, label="d12")
    r.tick(42.5)
    assert state(r)["sequence_state"] == "holding" and r.s.stats()["holds_started"] == 2


def test_an_nbirth_just_before_the_limit_drops_the_held():
    r = passive()
    gap(r)
    r.tick(5.5)
    r.tick(35.0)
    assert r.send("NBIRTH", 0, bdseq=0, at=35.4, label="NBIRTH'") == ["NBIRTH'"]
    r.tick(35.5)
    assert r.labels() == ["NBIRTH", "DBIRTH", "d2", "NBIRTH'"] and r.s.stats()["held_dropped_at_nbirth"] == 2


def test_an_nbirth_after_the_limit_is_an_ordinary_birth():
    r = passive()
    gap(r)
    r.tick(5.5)
    r.tick(35.5)
    assert r.send("NBIRTH", 0, bdseq=0, at=36.0, label="NBIRTH'") == ["NBIRTH'"]
    s = r.s.stats()
    assert (s["held_written_after_limit"], s["held_dropped_at_nbirth"], s["messages_dropped"]) == (2, 0, 0)


def test_the_limit_is_a_setting_counted_from_the_start_of_the_hold():
    r = passive(passive_hold_seconds=2.5)
    gap(r)
    r.tick(5.5)
    r.tick(7.5)
    assert r.s.stats()["held_written_after_limit"] == 0
    r.tick(8.0)
    assert r.labels()[3:] == ["d4", "d5"]
    assert r.s.stats()["passive_hold_seconds"] == 2.5


def test_ddata_from_a_device_unknown_here_is_held_and_written_after_the_limit_then_known():
    """Its DBIRTH reached the other host only. Tahu's off-by-one makes strict drop the next message too (held)."""
    r = passive(passive_hold_seconds=10)
    born(r)
    assert r.send("DDATA", 2, device="M200", at=1.0, label="m200") == []
    assert state(r)["sequence_state"] == "holding" and state(r)["holding_since"] == int(T0 * 1000)
    assert r.send("DDATA", 3, at=2.0, label="d3") == []
    r.tick(11.0)
    assert r.labels()[2:] == ["m200", "d3"]
    devices = {d["device_id"]: (d["online"], d["changed_by"]) for d in state(r)["devices"]}
    assert devices == {DEV: (True, "DBIRTH"), "M200": (True, "hold limit")}
    assert r.send("DDATA", 4, device="M200", at=12.0, label="m200 again") == ["m200 again"]
    assert not r.requests and r.s.stats()["rebirth_requests_blocked"] == 1


def test_a_dbirth_held_and_written_after_the_limit_gives_its_types():
    r = passive(passive_hold_seconds=10)
    gap(r)
    r.tick(5.5)
    r.send("DBIRTH", 6, device="M200", at=6.0, metrics=[pb.Payload.Metric(name="Speed", datatype=9, float_value=1.0)],
           label="dbirth")
    r.tick(15.5)
    assert r.labels()[3:] == ["d4", "d5", "dbirth"]
    r.send("DDATA", 7, device="M200", at=16.0, metrics=[pb.Payload.Metric(name="Speed", datatype=0, float_value=2.5)])
    import json
    speed = next(m for m in json.loads(r.rows[-1].msg)["metrics"] if m and m.get("name") == "Speed")
    assert speed == {"name": "Speed", "dataType": "Float", "value": 2.5}


# ----------------------------------------------------------------------------- the edges of C

def test_an_ndeath_while_holding_drops_the_held_as_strict():
    """The edge died: it can't answer the other host's request, so no NBIRTH says nothing: strict's drops stand."""
    strict, p = Run(), passive()
    for r in (strict, p):
        gap(r)
        r.tick(5.5)                                                               # the edge node set offline
        r.send("NDEATH", bdseq=0, at=6.0, label="death")
        r.tick(60.0)
    assert p.labels() == strict.labels() == ["NBIRTH", "DBIRTH", "d2"]
    s = p.s.stats()
    assert (s["held_dropped_at_ndeath"], s["held_written_after_limit"], s["dropped_node_offline"]) == (3, 0, 1)
    assert state(p)["sequence_state"] == "strict"


def test_an_ndeath_with_another_bdseq_doesnt_end_the_hold_and_isnt_written():
    r = passive()
    gap(r)
    r.tick(5.5)
    r.send("NDEATH", bdseq=9, at=6.0, label="stale death")                       # not its NBIRTH's bdSeq
    assert state(r)["sequence_state"] == "holding"
    r.tick(35.5)
    assert r.labels()[3:] == ["d4", "d5"] and r.s.stats()["dropped_bdseq_mismatch"] == 1


def test_a_reorder_timeout_after_an_ndeath_drops_what_came_before_it():
    strict, p = Run(), passive()
    for r in (strict, p):
        born(r, bdseq=4)
        r.send("NDATA", 3, at=1.0, label="n3")                                    # held: seq 2 missing
        r.send("NDEATH", bdseq=4, at=2.0, label="death")                          # accepted: the edge is gone
        r.tick(7.0)
        r.tick(60.0)
    assert p.labels() == strict.labels() == ["NBIRTH", "DBIRTH", "death"]
    assert p.s.stats()["holds_started"] == 0 and p.s.stats()["dropped_gap_timeout"] == 1


def test_data_held_after_an_ndeath_is_held_at_the_timeout():
    r = passive()
    born(r, bdseq=4)
    r.send("NDATA", 3, at=1.0, label="n3")                                        # before the death: dropped
    r.send("NDEATH", bdseq=4, at=2.0, label="death")
    r.send("DDATA", 9, at=3.0, label="d9")                                        # after it: the edge is alive
    r.tick(7.0)
    assert state(r)["sequence_state"] == "holding" and r.s.stats()["dropped_gap_timeout"] == 1
    r.tick(37.0)
    assert r.labels()[-1] == "d9" and r.s.stats()["held_written_after_limit"] == 1


def test_a_birth_repeating_an_alias_doesnt_hold():
    """Strict keeps that birth and what follows (it only asks for a rebirth): nothing to hold."""
    strict, p = Run(), passive()
    m = [pb.Payload.Metric(name="a", alias=1, datatype=3, int_value=1)]
    for r in (strict, p):
        r.send("NBIRTH", 0, bdseq=0, at=0.0, label="NBIRTH")
        r.send("DBIRTH", 1, metrics=m, at=0.1, label="first")
        r.send("DBIRTH", 2, metrics=m, at=6.0, label="again")
        r.send("DDATA", 3, at=6.1, label="d3")
    assert p.labels() == strict.labels() == ["NBIRTH", "first", "again", "d3"]
    assert p.s.stats()["holds_started"] == 0 and p.s.stats()["duplicate_aliases"] == 1 and not p.requests


def test_the_hold_is_capped(monkeypatch):
    monkeypatch.setattr(sequencer_module, "HOLD_MAX_MESSAGES", 5)
    r = passive()
    gap(r)
    r.tick(5.5)                                                                   # 2 held
    assert r.send("DDATA", 6, at=6.0, label="d6") == []
    assert r.send("DDATA", 7, at=6.1, label="d7") == []
    assert r.send("DDATA", 8, at=6.2, label="d8") == ["d4", "d5", "d6", "d7", "d8"]   # the 5th: written at once
    assert r.s.stats()["held_written_at_cap"] == 5 and state(r)["sequence_state"] == "strict"
    assert r.send("DDATA", 9, at=6.3, label="d9") == ["d9"]


def test_everything_held_is_written_at_a_stop():
    r = passive()
    gap(r)
    r.tick(5.5)                                                                   # Line A holding d4, d5
    r.send("NBIRTH", 0, bdseq=0, edge="Line B", at=6.0, label="NBIRTH B")
    r.send("NDATA", 2, edge="Line B", at=6.1, label="n2 B")                       # seq 1 missing: held for the reordering
    written = r.s.close()
    assert [_label(x) for x in written] == ["d4", "d5", "n2 B"]
    assert r.s.stats()["held_written_at_stop"] == 3 and r.s.stats()["messages_held"] == 0
    assert Run().s.close() == []                                                  # strict: nothing written (dropped)


# ----------------------------------------------------------------------------- no requests, settings, state

def test_strict_passive_never_asks_for_a_rebirth_but_decides_as_strict():
    r = passive()
    born(r)
    r.send("DDATA", 2, device="M200", at=0.5)                                     # unknown device
    r.send("DDATA", 5, at=0.6)                                                    # a gap
    r.tick(5.7)
    r.tick(11.0)
    s = r.s.stats()
    assert not r.requests and s["rebirth_requests"] == s["rebirth_requests_blocked"] == 2


def test_the_operators_request_doesnt_count_for_the_decisions():
    """The decisions mirror the other host's requests, which the connector's own operator request doesn't touch."""
    r = passive()
    born(r)
    r.s.rebirth_requested(GROUP, EDGE, 0.5)
    r.send("DDATA", 3, at=0.6)                                                    # seq 2 missing
    r.tick(5.7)
    assert r.s.stats()["rebirth_requests_rate_limited"] == 0 and state(r)["changed_by"] == "reorder timeout"


@pytest.mark.parametrize("seconds", [0, -1])
def test_the_limit_must_be_positive(seconds):
    with pytest.raises(ValueError, match="passive_hold_seconds"):
        Sequencer(sequence_handling=STRICT_PASSIVE, passive_hold_seconds=seconds)


def test_the_health_counts_the_states():
    r = passive()
    r.send("DDATA", 7, edge="Line B", at=0.0)                                     # keeping
    gap(r)
    r.tick(5.5)                                                                   # Line A holding
    s = r.s.stats()
    assert (s["edge_nodes_keeping"], s["edge_nodes_strict"], s["edge_nodes_holding"]) == (1, 0, 1)
    assert s["sequence_handling"] == "strict_passive" and s["passive_hold_seconds"] == 30.0


def test_edge_nodes_show_the_sequence_state():
    r = passive()
    r.send("DDATA", 7, edge="Line B", at=2.0)
    nodes = {n["edge_node_id"]: n for n in r.s.edge_nodes()}
    assert nodes["Line B"] == {"group_id": GROUP, "edge_node_id": "Line B", "online": None, "since": 2000,
                               "changed_by": None, "bdseq": None,
                               "devices": [{"device_id": DEV, "online": None, "since": None, "changed_by": None}],
                               "sequence_state": "keeping", "holding_since": None, "held": 0}
    born(r, at=3.0)
    n = state(r)
    assert (n["sequence_state"], n["holding_since"], n["held"], n["online"]) == ("strict", None, 0, True)


def test_strict_and_keep_all_dont_show_or_count_it():
    for mode in ("strict", "keep_all"):
        r = Run(sequence_handling=mode)
        born(r)
        assert "sequence_state" not in r.s.edge_nodes()[0] and "held_written_after_limit" not in r.s.stats()


# ----------------------------------------------------------------------------- a strict source switched to it

def test_a_strict_source_switched_to_strict_passive_keeps_and_holds_from_then_on():
    """on_rebirth_refused: strict_passive. What strict held for edge nodes never born is written (keeping); a gap
    in progress is held for the NBIRTH from the timeout on, not dropped."""
    r = Run(clock=lambda: T0)                                                     # strict
    r.send("DDATA", 7, edge="Line B", at=0.0, label="b7")                         # never born: held (strict)
    gap(r)                                                                        # Line A: d4, d5 held
    written = r.s.passive_from_now()
    assert [_label(x) for x in written] == ["b7"]
    assert r.s.mode == STRICT_PASSIVE and r.s.block_auto_rebirth
    assert r.send("DDATA", 9, edge="Line B", at=0.5, label="b9") == ["b9"]         # keeping
    r.tick(5.5)
    assert state(r)["sequence_state"] == "holding" and r.s.stats()["messages_dropped"] == 0
    r.tick(35.5)
    assert r.labels()[-2:] == ["d4", "d5"] and r.s.stats()["rows_kept_before_nbirth"] == 2
    assert r.s.passive_from_now() == []


def test_after_the_switch_an_edge_node_strict_set_offline_holds_instead_of_dropping():
    r = Run(clock=lambda: T0)
    gap(r)
    r.tick(5.5)                                                                   # strict: dropped, a request, offline
    assert len(r.requests) == 1 and r.s.stats()["dropped_gap_timeout"] == 2
    r.s.passive_from_now()
    assert r.send("DDATA", 6, at=6.0, label="d6") == []
    r.tick(11.5)                                                                  # held for the NBIRTH, no request
    r.tick(41.5)
    assert r.labels()[-1] == "d6" and r.s.stats()["held_written_after_limit"] == 1
    assert len(r.requests) == 1


def test_the_switch_remembers_an_ndeath_for_the_timeout_rule():
    r = Run(clock=lambda: T0)
    born(r, bdseq=4)
    r.send("NDATA", 3, at=1.0, label="n3")                                        # held: seq 2 missing
    r.send("NDEATH", bdseq=4, at=2.0, label="death")
    r.s.passive_from_now()
    r.tick(7.0)
    assert r.s.stats()["holds_started"] == 0 and r.s.stats()["dropped_gap_timeout"] == 1

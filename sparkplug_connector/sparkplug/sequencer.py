# Copyright (c) 2014-2022 Cirrus Link Solutions and others
#
# This program and the accompanying materials are made available under the
# terms of the Eclipse Public License 2.0 which is available at
# http://www.eclipse.org/legal/epl-2.0.
#
# SPDX-License-Identifier: EPL-2.0
#
# A Python translation of the decisions in Eclipse Tahu 1.0.21's host library (tahu-host, tag v1.0.21):
# org.eclipse.tahu.host.seq.SequenceReorderManager and SequenceReorderMap, org.eclipse.tahu.host.TahuPayloadHandler,
# org.eclipse.tahu.host.manager.SparkplugEdgeNode and SparkplugDevice, org.eclipse.tahu.host.model.HostApplicationMetricMap.
"""Rebirth requests, ``seq`` reordering and drop-until-rebirth as a Sparkplug host application on Eclipse Tahu.

A port of the decisions of Tahu 1.0.21's host library (the classes above), quirks included (each marked
``Tahu quirk``); the one deliberate difference is marked ``Deviation``:

1. **Reordering**, on arrival, one queue and one expected ``seq`` per edge node (its devices' messages share them):
   NBIRTH sets the expected ``seq`` to 0; NDEATH goes on at once; a message without ``seq`` is dropped; the expected
   ``seq`` goes on (255 -> 0) and the held successors follow; any other ``seq`` is held. Once a second (``tick``),
   an edge node that has held messages and handled none in order for the timeout (default 5 s) loses them, its
   expected ``seq`` goes back to 0 and a rebirth is requested. A passing NBIRTH first drops the held messages older
   than itself.
2. **State checks**, for each message the reordering hands on: births bring an edge node and its devices online,
   deaths take them offline (NDEATH only with the NBIRTH's ``bdSeq``); data from an unknown or offline edge node or
   an unknown device asks for a rebirth and is dropped; each edge node's own ``seq`` check. Only the messages that
   pass get a row.
3. **Rebirth requests**: at most one per edge node per 5 s; at the reorder timeout a known edge node is first set
   offline (so its data is dropped until the NBIRTH). ``block_auto_rebirth`` stops them being sent, not decided.
4. **The births' metric types** (``HostApplicationMetricMap``): a metric sent without a datatype decodes with the type
   the births gave it (``tahu_json.MetricTypes``); a birth repeating an alias asks for a rebirth.
5. **The edge nodes' and devices' state** (``edge_nodes``): online or offline since when, with Sparkplug's times: a
   birth's own timestamp, an NDEATH's receipt (the host's UTC time: the MQTT server may send it as the will), a
   DDEATH's timestamp, and the host's time when the reorder timeout sets an edge node offline.

``strict``: the rows are those Tahu hands on, in its order (a held row's ``inserted_at`` is when it is released).
``keep_all``: every message gets its row at once; the same decisions run alongside, for the rebirth requests and
counted drops. Strict needs rebirth requests (only a rebirth ends an edge node's drops), so a source whose requests
are refused switches to ``keep_all`` (``keep_all_from_now``), to ``strict_passive`` (``passive_from_now``) or stays
strict, as configured. No I/O: ``now`` (monotonic seconds) is passed in, and the rebirth requests go to a callback.

``strict_passive``: strict for a connector next to another host application that asks for the rebirths (this one sends
no automatic request; the decisions run and are counted as blocked). Per edge node:

- **synced** on its first message, for an edge node not born since the start: that message counts as in order (the
  other host knows the edge node and handled the ones before), the edge node as online and every device that sends
  data as born, its first NDEATH's ``bdSeq`` as its birth's; strict from that message on. One with an earlier ``seq``
  within the reorder timeout is from before it (written at once). An NDEATH first: known and offline, its ``seq``
  from the next message. What every host
  drops (no ``seq``, an NDEATH without ``bdSeq``) syncs nothing.
- **strict** from an NBIRTH on, exactly as ``strict``.
- **holding** where strict would drop and ask for a rebirth (the reorder timeout; NDATA or DDATA from an offline edge
  node; DDATA from an unknown device): strict runs on unchanged, but what it drops for the edge node is held. An
  NBIRTH strict accepts (the other host saw the gap too and asked), or an NDEATH with the NBIRTH's ``bdSeq`` (the edge
  is gone: it can't answer a request), drops them as strict did; ``passive_hold_seconds`` without either (only this
  connector saw it) writes them, in arrival order, and the edge node goes on strict from the last one. A reorder
  timeout drops as strict what arrived before the edge node's NDEATH. At most ``HOLD_MAX_MESSAGES`` per edge node
  (then written as at the limit); everything held is written when the source stops.
"""
from __future__ import annotations

import dataclasses
import logging
import time
from collections import Counter
from typing import Callable

from sparkplug_connector.sparkplug import sparkplug_b_pb2 as spb
from sparkplug_connector.sparkplug import tahu_json
from sparkplug_connector.sparkplug.raw_row import Outcome, RawRow
from sparkplug_connector.sparkplug.tahu_json import METRIC_TYPE_CODES, MetricTypes

logger = logging.getLogger(__name__)

STRICT, KEEP_ALL, STRICT_PASSIVE = "strict", "keep_all", "strict_passive"
MODES = (STRICT, KEEP_ALL, STRICT_PASSIVE)
DEFAULT_REORDER_TIMEOUT_MS = 5000      # sequence_reordering_timeout
DEFAULT_PASSIVE_HOLD_S = 30.0          # passive_hold_seconds: how long strict_passive waits for the other host's NBIRTH
HOLD_MAX_MESSAGES = 5000               # strict_passive: held messages per edge node at most (then written)
TICK_S = 1.0                           # SequenceReorderManager's timer
REBIRTH_LIMIT_S = 5.0                  # TahuPayloadHandler: one rebirth request per edge node per 5 s
_TEMPLATE = METRIC_TYPE_CODES["Template"]
# bdSeq's types Tahu reads as a long (SparkplugUtil.convertSeqNumber); any other fails the message
_BDSEQ_TYPES = frozenset({"Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64"})
# why a message gets no row (dropped_<reason>)
REASONS = ("gap_timeout", "pruned_at_nbirth", "replaced_seq", "no_seq", "unknown_node", "node_offline",
           "unknown_device", "device_offline", "no_bdseq", "bdseq_mismatch", "seq_check", "invalid_birth",
           "undecodable", "shutdown")
# strict_passive: dropped whatever the edge node's state (never held)
_ALWAYS_DROPPED = frozenset({"no_seq", "no_bdseq", "invalid_birth", "undecodable", "shutdown"})
PASSIVE_COUNTERS = ("synced_on_first_message", "rows_from_before_sync", "holds_started", "held_dropped_at_nbirth", "held_dropped_at_ndeath",
                    "held_written_after_limit", "held_written_at_cap", "held_written_at_stop")


def rebirth_payload(timestamp_ms: int) -> bytes:
    """The NCMD: payload timestamp, no ``seq``, ``Node Control/Rebirth`` = true (Boolean, same timestamp)."""
    p = spb.Payload(timestamp=timestamp_ms)
    m = p.metrics.add()
    m.name, m.timestamp, m.datatype, m.is_null, m.boolean_value = "Node Control/Rebirth", timestamp_ms, 11, False, True
    return p.SerializeToString()


def rebirth_topic(group_id: str, edge_node_id: str) -> str:
    return f"spBv1.0/{group_id}/NCMD/{edge_node_id}"


class _Queue:
    """SequenceReorderMap: the edge node's expected ``seq`` and the messages held for a missing one."""
    __slots__ = ("expected", "last_update", "held")

    def __init__(self, now: float):
        self.expected = 0
        self.last_update = now
        self.held: dict[int, Outcome] = {}


class _Node:
    """SparkplugEdgeNode, with its devices' online flags (SparkplugDevice); since when and what changed them."""
    __slots__ = ("online", "birth_bdseq", "last_seq", "devices", "since", "changed_by", "device_since", "synced")

    def __init__(self) -> None:
        self.synced = False                                     # strict_passive: on its first message, no NBIRTH yet
        self.online = False
        self.birth_bdseq: int | None = None
        self.last_seq: int | None = None
        self.devices: dict[str, bool] = {}
        self.since: int | None = None                           # epoch ms
        self.changed_by: str | None = None
        self.device_since: dict[str, tuple[int, str]] = {}      # device: (epoch ms, what changed it)

    def mark(self, online: bool, ms: int, by: str) -> None:
        self.online, self.since, self.changed_by = online, ms, by

    def mark_device(self, device: str, online: bool, ms: int, by: str) -> None:
        self.devices[device] = online
        self.device_since[device] = (ms, by)


class _Hold:
    """strict_passive: an edge node holding what strict drops, since when (monotonic s, epoch ms), with strict's reasons."""
    __slots__ = ("since", "since_ms", "items")

    def __init__(self, now: float, ms: int):
        self.since, self.since_ms = now, ms
        self.items: list[tuple[Outcome, str]] = []


class _MetricMap:
    """One edge node's or device's MetricMap in HostApplicationMetricMap: its births' aliases and types."""
    __slots__ = ("alias_to_name", "types")

    def __init__(self) -> None:
        self.alias_to_name: dict[int, str] = {}
        self.types = MetricTypes()


class Sequencer:
    """One Sparkplug source's Tahu host decisions (see the module docstring)."""

    def __init__(self, sequence_handling: str = STRICT, reorder_timeout_ms: int = DEFAULT_REORDER_TIMEOUT_MS,
                 block_auto_rebirth: bool = False, request_rebirth: Callable[[str, str], None] | None = None,
                 name: str = "sparkplug", clock: Callable[[], float] = time.time,
                 passive_hold_seconds: float = DEFAULT_PASSIVE_HOLD_S):
        if sequence_handling not in MODES:
            raise ValueError(f"sequence_handling must be {', '.join(MODES[:-1])} or {MODES[-1]}, not {sequence_handling!r}")
        if reorder_timeout_ms <= 0:
            raise ValueError(f"sequence_reordering_timeout must be a positive number of milliseconds, not {reorder_timeout_ms!r}")
        if isinstance(passive_hold_seconds, bool) or not isinstance(passive_hold_seconds, (int, float)) \
                or not passive_hold_seconds > 0:
            raise ValueError(f"passive_hold_seconds must be a positive number of seconds, not {passive_hold_seconds!r}")
        self.mode = sequence_handling
        self.timeout_s = reorder_timeout_ms / 1000.0
        self.hold_s = float(passive_hold_seconds)
        # strict_passive never sends an automatic request: decided and counted as blocked
        self.block_auto_rebirth = block_auto_rebirth or sequence_handling == STRICT_PASSIVE
        self._request = request_rebirth
        self._name = name
        self._clock = clock                             # the host's UTC time (seconds), for the edge node state
        self._queues: dict[tuple[str, str], _Queue] = {}
        self._nodes: dict[tuple[str, str], _Node] = {}
        self._maps: dict[tuple[str, str], dict[str | None, _MetricMap]] = {}
        self._last_request: dict[tuple[str, str], float] = {}
        self.counters: Counter[str] = Counter()
        # strict_passive: the edge nodes synced on a first message (when, its seq), holding, and their NDEATH's receipt
        self._sync: dict[tuple[str, str], tuple[float, int]] = {}
        self._seq_unknown: set[tuple[str, str]] = set()        # known from an NDEATH only (no seq seen yet)
        self._holds: dict[tuple[str, str], _Hold] = {}
        self._died: dict[tuple[str, str], int] = {}

    # ------------------------------------------------------------------ input

    def on_message(self, outcome: Outcome, now: float) -> list[RawRow]:
        """The rows to write now for a message that has a row (``raw_row.convert``)."""
        if self.mode == KEEP_ALL:
            typed = self._typed(outcome)            # with the births' types as they are now
            self._reorder(outcome, now)
            return [outcome.row if typed is None else typed[2]]
        if self.mode == STRICT_PASSIVE:
            t = outcome.topic
            key = (t.group_id, t.edge_node_id)
            if key not in self._nodes and t.message_type != "NBIRTH":
                rows = self._first(outcome, key, now)
            elif key in self._seq_unknown and t.message_type not in ("NBIRTH", "NDEATH"):
                rows = self._first_seq(outcome, key, now)       # known from an NDEATH only: its seq not yet
            else:
                if t.message_type == "NBIRTH":
                    self._seq_unknown.discard(key)
                rows = self._reorder(outcome, now)
            if key in self._holds and self._held(key) >= HOLD_MAX_MESSAGES:
                logger.warning("[%s] %s/%s: %d messages held: written now (at most %d per edge node)", self._name,
                               *key, self._held(key), HOLD_MAX_MESSAGES)
                rows += self._release(key, now, "at_cap")
            return rows
        return self._reorder(outcome, now)

    def tick(self, now: float) -> list[RawRow]:
        """Once a second: an edge node whose held messages have waited the timeout loses them and asks for a rebirth.
        strict_passive: the edge nodes holding for ``passive_hold_seconds`` get the held rows (returned)."""
        rows: list[RawRow] = []
        if self.mode == STRICT_PASSIVE:
            for key in [k for k, h in self._holds.items() if now - h.since >= self.hold_s]:
                logger.info("[%s] %s/%s: no NBIRTH within %g s: %d held messages written", self._name, *key,
                            self.hold_s, self._held(key))
                rows += self._release(key, now, "after_limit")
        for key, q in self._queues.items():
            if q.held and now - q.last_update > self.timeout_s:
                node = self._nodes.get(key)
                if self.mode == STRICT_PASSIVE and node is not None:
                    died = self._died.get(key)      # what came before the edge node's NDEATH: dropped (no birth can come)
                    after = [h for h in q.held.values() if died is None or h.row.inserted_at > died]
                    if after:
                        self._start_hold(key, now)
                    logger.info("[%s] %s/%s: no seq %d for %.0f ms: %d messages held for the NBIRTH, %d dropped "
                                "(strict_passive: no rebirth request)", self._name, *key, q.expected,
                                self.timeout_s * 1000, len(after), len(q.held) - len(after))
                    for held in q.held.values():
                        self._drop(held, "gap_timeout", hold=died is None or held.row.inserted_at > died)
                else:
                    logger.info("[%s] %s/%s: no seq %d for %.0f ms: %d held messages dropped, rebirth requested",
                                self._name, *key, q.expected, self.timeout_s * 1000, len(q.held))
                    for held in q.held.values():
                        self._drop(held, "gap_timeout")
                q.held.clear()
                q.expected = 0
                q.last_update = now
                self._request_rebirth(key, now, node)
        return rows

    def close(self) -> list[RawRow]:
        """The source stops: what is held is dropped (a Tahu host application loses its queue the same way).
        strict_passive: written (returned), each edge node's in arrival order (unsure whether the other host dropped them;
        after a restart the edge node syncs on its first message anyway)."""
        if self.mode == STRICT_PASSIVE:
            rows: list[RawRow] = []
            for key, q in list(self._queues.items()):
                if key in self._holds or q.held:
                    rows += self._release(key, None, "at_stop")
            return rows
        for q in self._queues.values():
            for held in q.held.values():
                self._drop(held, "shutdown")
            q.held.clear()
        return []

    def stats(self) -> dict:
        """Counters; in ``keep_all`` the drops are what strict would drop (every message is written)."""
        c = self.counters
        out = {
            "sequence_handling": self.mode,
            "messages_held": sum(len(q.held) for q in self._queues.values()) + sum(len(h.items) for h in self._holds.values()),
            "messages_reordered": c["messages_reordered"],
            "messages_dropped": c["messages_dropped"],
            **{f"dropped_{r}": c[f"dropped_{r}"] for r in REASONS},
            "rebirth_requests": c["rebirth_requests"],
            "rebirth_requests_rate_limited": c["rebirth_requests_rate_limited"],
            "rebirth_requests_blocked": c["rebirth_requests_blocked"],
            "duplicate_aliases": c["duplicate_aliases"],
        }
        if self.mode == STRICT_PASSIVE:
            synced = sum(1 for k, n in self._nodes.items() if n.synced and k not in self._holds)
            out.update(passive_hold_seconds=self.hold_s, edge_nodes_synced=synced,
                       edge_nodes_strict=len(self._nodes) - synced - len(self._holds), edge_nodes_holding=len(self._holds),
                       **{k: c[k] for k in PASSIVE_COUNTERS})
        return out

    def edge_nodes(self) -> list[dict]:
        """Each edge node the decisions know, and its devices: online or offline, since when (epoch ms) and what
        changed it (``NBIRTH``, ``NDEATH``, ``DBIRTH``, ``DDEATH``, ``reorder timeout``)."""
        passive = self.mode == STRICT_PASSIVE
        out = []
        for (group_id, edge_node_id), n in sorted(self._nodes.items()):
            key = (group_id, edge_node_id)
            devices = [{"device_id": d, "online": online, "since": n.device_since.get(d, (None, None))[0],
                        "changed_by": n.device_since.get(d, (None, None))[1]} for d, online in sorted(n.devices.items())]
            entry = {"group_id": group_id, "edge_node_id": edge_node_id, "online": n.online, "since": n.since,
                     "changed_by": n.changed_by, "bdseq": n.birth_bdseq, "devices": devices}
            if passive:
                hold = self._holds.get(key)
                entry.update(sequence_state="holding" if hold else "synced" if n.synced else "strict",
                             holding_since=hold.since_ms if hold else None, held=self._held(key) if hold else 0)
            out.append(entry)
        return out

    def rebirth_requested(self, group_id: str, edge_node_id: str, now: float) -> None:
        """A rebirth request sent outside these decisions (an operator's): it counts for the 5 s limit, so an
        automatic one doesn't follow right behind it. strict_passive sends none: its decisions mirror the other host's
        requests, which this one doesn't touch."""
        if self.mode != STRICT_PASSIVE:
            self._last_request[(group_id, edge_node_id)] = now

    def keep_all_from_now(self) -> list[RawRow]:
        """Switch to ``keep_all`` (rebirths can't be requested any more): the held messages get their rows now, in
        their edge nodes' ``seq`` order, and stay held for the decisions."""
        if self.mode == KEEP_ALL:
            return []
        self.mode = KEEP_ALL
        rows = []
        for q in self._queues.values():
            for seq in sorted(q.held, key=lambda s: (s - q.expected) % 256):
                typed = self._typed(q.held[seq])
                rows.append(q.held[seq].row if typed is None else typed[2])
        return rows

    def passive_from_now(self, now: float) -> list[RawRow]:
        """Switch a strict sequencer to ``strict_passive`` (its rebirth requests were refused; another host is to ask):
        no more requests; what it held for edge nodes never born goes through strict_passive again, in arrival order
        (synced on the first of them), and a gap in progress is held for the NBIRTH from its timeout on. An edge node
        an NDEATH took offline keeps that NDEATH for the timeout rule."""
        if self.mode != STRICT:
            return []
        self.mode, self.block_auto_rebirth = STRICT_PASSIVE, True
        rows: list[RawRow] = []
        for key, q in self._queues.items():
            node = self._nodes.get(key)
            if node is None and q.held:
                held = sorted(q.held.values(), key=lambda o: o.row.inserted_at)
                q.held.clear()
                for o in held:
                    rows += self.on_message(o, now)
            elif node is not None and not node.online and node.changed_by == "NDEATH" and node.since is not None:
                self._died[key] = node.since
        return rows

    # ------------------------------------------------------------------ 1. reordering (SequenceReorderManager)

    def _reorder(self, o: Outcome, now: float) -> list[RawRow]:
        t = o.topic
        key = (t.group_id, t.edge_node_id)
        q = self._queues.get(key)
        if q is None:
            q = self._queues[key] = _Queue(now)
        if t.message_type == "NBIRTH":
            q.expected = 0
        elif t.message_type == "NDEATH":
            rows = self._handle(o, now)
            if self.mode == STRICT_PASSIVE:
                self._after_ndeath(key, o, rows)
            return rows
        seq = o.full.get("seq")
        if seq is None:
            return self._drop(o, "no_seq")
        if seq != q.expected:
            if self._sync and t.message_type != "NBIRTH" and key in self._sync:
                at, first = self._sync[key]
                if now - at <= self.timeout_s and 0 < (first - seq) % 256 < 128:
                    return self._before_sync(o, key)
            replaced = q.held.get(seq)
            if replaced is not None:
                self._drop(replaced, "replaced_seq")
            q.held[seq] = o
            return []
        q.expected = _next(q.expected)
        q.last_update = now
        if t.message_type == "NBIRTH":
            self._prune(q, o.full.get("timestamp"))
        rows = self._handle(o, now)
        if t.message_type == "NBIRTH" and rows and self.mode == STRICT_PASSIVE:
            self._resolve(key, "nbirth")            # strict from here: the held ones dropped, as strict did
            self._died.pop(key, None)
            self._sync.pop(key, None)
        nxt = _next(seq)
        while q.held:
            held = q.held.pop(nxt, None)
            if held is None:
                break
            q.expected = _next(q.expected)
            q.last_update = now
            self.counters["messages_reordered"] += 1
            rows += self._handle(held, now, inserted_at=o.row.inserted_at)
            nxt = _next(nxt)
        return rows

    def _prune(self, q: _Queue, nbirth_timestamp: int | None) -> None:
        """SequenceReorderMap.prune: the held messages older than the NBIRTH are dropped."""
        if nbirth_timestamp is None:
            logger.error("[%s] an NBIRTH without a timestamp: held messages not pruned", self._name)
            return
        for seq, held in list(q.held.items()):
            ts = held.full.get("timestamp")
            if ts is not None and ts < nbirth_timestamp:
                del q.held[seq]
                self._drop(held, "pruned_at_nbirth")

    # ------------------------------------------------------------------ 2. state checks (TahuPayloadHandler)

    def _handle(self, o: Outcome, now: float, inserted_at: int | None = None) -> list[RawRow]:
        typed = self._typed(o)
        if typed is None:
            return self._drop(o, "undecodable")
        _, decoded, row = typed                     # Deviation: the checks read the payload decompressed (below)
        if inserted_at is not None:
            row = dataclasses.replace(row, inserted_at=inserted_at)
        t = o.topic
        key = (t.group_id, t.edge_node_id)
        node = self._nodes.get(key)
        kind, device = t.message_type, t.device_id
        if kind == "NBIRTH":
            if node is None:
                node = self._nodes[key] = _Node()
            self._maps.pop(key, None)               # the edge node's and its devices' births' types
            try:
                bdseq = _bdseq(decoded)
            except ValueError:
                return self._drop(o, "invalid_birth")
            if decoded.get("timestamp") is None or bdseq is None:
                return self._drop(o, "invalid_birth")
            node.birth_bdseq, node.last_seq, node.synced = bdseq, decoded.get("seq"), False
            node.mark(True, decoded["timestamp"], "NBIRTH")
            self._births(key, None, decoded["metrics"], now)
            return [row]
        if kind == "DBIRTH":
            if node is None:
                return self._drop(o, "unknown_node")
            birth_ms = _timestamp(decoded, row.inserted_at)
            if device not in node.devices:          # Tahu quirk: a new device starts online, even if the seq check fails
                node.mark_device(device, True, birth_ms, "DBIRTH")
            if not _seq_check(node, decoded.get("seq")):
                return self._drop(o, "seq_check")
            node.mark_device(device, True, birth_ms, "DBIRTH")
            self._births(key, device, decoded["metrics"], now)
            return [row]
        if kind == "NDATA":
            if node is None or not node.online:
                self._request_rebirth(key, now)
                if self.mode == STRICT_PASSIVE and node is not None:
                    self._start_hold(key, now)
                return self._drop(o, "unknown_node" if node is None else "node_offline")
            return [row] if _seq_check(node, decoded.get("seq")) else self._drop(o, "seq_check")
        if kind == "DDATA":
            if node is not None and node.synced and device not in node.devices:   # born at the other host
                node.mark_device(device, True, row.inserted_at, "first message")
            if node is None or device not in node.devices or not node.online:
                self._request_rebirth(key, now)
                if self.mode == STRICT_PASSIVE and node is not None:
                    self._start_hold(key, now)
                return self._drop(o, "unknown_node" if node is None else "unknown_device" if device not in node.devices
                                  else "node_offline")
            return [row] if _seq_check(node, decoded.get("seq")) else self._drop(o, "seq_check")
        if kind == "NDEATH":
            try:
                bdseq = _bdseq(decoded)
            except ValueError:
                return self._drop(o, "no_bdseq")
            if node is None or bdseq is None:
                return self._drop(o, "unknown_node" if node is None else "no_bdseq")
            if node.synced and node.birth_bdseq is None:    # its NBIRTH unseen: the first NDEATH's bdSeq is taken
                node.birth_bdseq = bdseq
            if not node.online:
                return self._drop(o, "node_offline")
            if bdseq != node.birth_bdseq:
                return self._drop(o, "bdseq_mismatch")
            node.mark(False, row.inserted_at, "NDEATH")     # received now: the host's time, not the payload's
            node.synced = False
            for d, online in node.devices.items():
                if online:                                  # one a DDEATH took offline keeps its time
                    node.mark_device(d, False, row.inserted_at, "NDEATH")
            return [row]
        # DDEATH
        if node is not None and node.synced and device not in node.devices:       # born at the other host
            node.mark_device(device, True, row.inserted_at, "first message")
        online = None if node is None else node.devices.get(device)
        if online is None or not node.online or not online:
            return self._drop(o, "unknown_node" if node is None else "unknown_device" if online is None
                              else "node_offline" if not node.online else "device_offline")
        if not _seq_check(node, decoded.get("seq")):
            return self._drop(o, "seq_check")
        node.mark_device(device, False, _timestamp(decoded, row.inserted_at), "DDEATH")
        return [row]

    def _typed(self, o: Outcome) -> tuple[dict, dict, RawRow] | None:
        """The message decoded with the births' types of its edge node or device (None: undecodable then): the
        payload as received, decompressed, and its row. Deviation: Tahu's checks read the payload as received; a
        compressed one carries only ``seq`` outside (Tahu's own compression), so a compressed birth would never pass
        and its edge node would be asked for a rebirth every 5 s: the checks and the reordering read it decompressed."""
        t = o.topic
        m = self._maps.get((t.group_id, t.edge_node_id), {}).get(t.device_id)
        if m is None or m.types.empty or not (tahu_json.untyped(o.decoded) or tahu_json.untyped(o.full)):
            return o.decoded, o.full, o.row
        try:
            decoded = tahu_json.decode(o.payload, m.types)
            full = tahu_json.decompress(decoded, m.types)
            return decoded, full, dataclasses.replace(o.row, msg=tahu_json.dumps(full))
        except Exception as e:  # noqa: BLE001 - as any undecodable payload
            logger.warning("[%s] %s undecodable with its births' types: %s", self._name, o.row.msg_topic, e)
            return None

    def _births(self, key: tuple[str, str], device: str | None, metrics: list, now: float) -> None:
        """The birth's metrics into the births' types; a repeated alias asks for a rebirth. Tahu quirk: the first
        metric that can't be added (null, no name, no type) ends the loop (an exception there)."""
        maps = self._maps.setdefault(key, {})
        for m in metrics:
            if m is None:
                return
            alias = m.get("alias")
            if alias is not None:
                existing = maps.get(device)
                if existing is not None and alias in existing.alias_to_name:
                    logger.warning("[%s] %s/%s: a birth repeats alias %d: rebirth requested", self._name, *key, alias)
                    self.counters["duplicate_aliases"] += 1
                    self._request_rebirth(key, now)
                    return
            if not _add_metric(maps, device, m.get("name"), m):
                return

    # ------------------------------------------------------------------ 3. rebirth requests

    def _request_rebirth(self, key: tuple[str, str], now: float, node: _Node | None = None) -> None:
        last = self._last_request.get(key)
        if last is not None and now - last < REBIRTH_LIMIT_S:
            self.counters["rebirth_requests_rate_limited"] += 1
            return
        self._last_request[key] = now
        if node is not None and node.online:        # its data is dropped until the NBIRTH (offline: keeps its time)
            node.mark(False, int(self._clock() * 1000), "reorder timeout")
        self.counters["rebirth_requests"] += 1
        if self.block_auto_rebirth:
            self.counters["rebirth_requests_blocked"] += 1
            return
        if self._request is not None:
            self._request(*key)

    # ------------------------------------------------------------------ 4. strict_passive

    def _first(self, o: Outcome, key: tuple[str, str], now: float) -> list[RawRow]:
        """An edge node not born since the start: synced on its first message, which counts as in order (the other host
        knows the edge node and handled the ones before); strict from it. An NDEATH first makes it known and offline.
        Without a ``seq`` (an NDEATH: a ``bdSeq``) it is dropped, as every host drops it, and nothing syncs."""
        typed = self._typed(o)
        if typed is None:
            return self._drop(o, "undecodable")
        _, decoded, row = typed
        if o.topic.message_type == "NDEATH":
            try:
                bdseq = _bdseq(decoded)
            except ValueError:
                bdseq = None
            if bdseq is None:
                return self._drop(o, "no_bdseq")
            node = self._nodes[key] = _Node()
            node.birth_bdseq = bdseq
            node.mark(False, row.inserted_at, "NDEATH")
            self._died[key] = row.inserted_at
            self._seq_unknown.add(key)
            return [row]
        seq = o.full.get("seq")
        if seq is None:
            return self._drop(o, "no_seq")
        node = self._nodes[key] = _Node()
        node.synced = True
        node.mark(True, row.inserted_at, "first message")
        node.last_seq = (seq - 1) % 256                     # the seq check passes for this one
        q = self._queues.get(key)
        if q is None:
            q = self._queues[key] = _Queue(now)
        q.expected, q.last_update = seq, now
        self._sync[key] = (now, seq)
        self.counters["synced_on_first_message"] += 1
        logger.info("[%s] %s/%s: not born since the start: synced on its first message (seq %d)", self._name, *key, seq)
        return self._reorder(o, now)

    def _first_seq(self, o: Outcome, key: tuple[str, str], now: float) -> list[RawRow]:
        """An edge node known from an NDEATH only (its first message): the next message with a ``seq`` gives it, as the
        other host has it, then strict (the edge node is offline: its data is held for the NBIRTH)."""
        seq = o.full.get("seq")
        if seq is None:
            return self._drop(o, "no_seq")
        self._seq_unknown.discard(key)
        q = self._queues.get(key)
        if q is None:
            q = self._queues[key] = _Queue(now)
        q.expected, q.last_update = seq, now
        self._nodes[key].last_seq = (seq - 1) % 256
        self.counters["synced_on_first_message"] += 1
        return self._reorder(o, now)

    def _before_sync(self, o: Outcome, key: tuple[str, str]) -> list[RawRow]:
        """Soon after the sync, a message with an earlier ``seq``: the first one seen came out of order, and this one
        is from before it (the other host handled it in order): its row now, nothing else changes."""
        typed = self._typed(o)
        if typed is None:
            return self._drop(o, "undecodable")
        node, device = self._nodes.get(key), o.topic.device_id
        if node is not None and node.synced and device is not None and device not in node.devices:
            node.mark_device(device, True, o.row.inserted_at, "first message")
        self.counters["rows_from_before_sync"] += 1
        return [typed[2]]

    def _start_hold(self, key: tuple[str, str], now: float) -> None:
        if key not in self._holds:
            self._holds[key] = _Hold(now, int(self._clock() * 1000))
            self.counters["holds_started"] += 1

    def _held(self, key: tuple[str, str]) -> int:
        hold, q = self._holds.get(key), self._queues.get(key)
        return (len(hold.items) if hold else 0) + (len(q.held) if q else 0)

    def _after_ndeath(self, key: tuple[str, str], o: Outcome, rows: list[RawRow]) -> None:
        """An NDEATH with the NBIRTH's ``bdSeq`` while holding: the edge is gone, it can't answer the other host's
        request, so no NBIRTH says nothing: strict's drops stand. Accepted (or so): what came before it times out as
        strict."""
        node = self._nodes.get(key)
        if node is None:
            return
        if key in self._holds:
            try:
                bdseq = _bdseq(o.full)
            except ValueError:
                bdseq = None
            if bdseq is None or bdseq != node.birth_bdseq:
                return
            self._resolve(key, "ndeath")
        elif not rows:
            return
        self._died[key] = o.row.inserted_at

    def _resolve(self, key: tuple[str, str], why: str) -> None:
        """An NBIRTH or the edge node's NDEATH: the held ones dropped with strict's reasons."""
        hold = self._holds.pop(key, None)
        if hold is None:
            return
        logger.info("[%s] %s/%s: %s: %d held messages dropped (as strict)", self._name, *key, why.upper(), len(hold.items))
        for o, reason in hold.items:
            self._drop(o, reason, hold=False)
            self.counters[f"held_dropped_at_{why}"] += 1

    def _release(self, key: tuple[str, str], now: float | None, why: str) -> list[RawRow]:
        """No NBIRTH within the limit (or the cap, or the stop): the held messages (strict's drops and its reorder
        queue) get their rows in arrival order, stamped now; then the edge node goes on strict from the last one
        (online, its last ``seq``, the devices and the births' types of the held messages)."""
        hold, q = self._holds.pop(key, None), self._queues.get(key)
        items = [o for o, _ in hold.items] if hold else []
        if q is not None:
            items += q.held.values()
            q.held.clear()
        items.sort(key=lambda o: o.row.inserted_at)          # stable: arrival order
        node = self._nodes.get(key)
        ms = int(self._clock() * 1000)
        rows: list[RawRow] = []
        last_seq = None
        for o in items:
            typed = self._typed(o)
            if typed is None:
                self._drop(o, "undecodable", hold=False)
                continue
            _, decoded, row = typed
            kind, device = o.topic.message_type, o.topic.device_id
            if kind == "NDEATH":                               # not the NBIRTH's bdSeq (that one ends the hold)
                self._drop(o, "bdseq_mismatch", hold=False)
                continue
            if kind == "NBIRTH":
                try:
                    bdseq = _bdseq(decoded)
                except ValueError:
                    bdseq = None
                if decoded.get("timestamp") is None or bdseq is None:
                    self._drop(o, "invalid_birth", hold=False)
                    continue
                node = self._nodes.setdefault(key, _Node())
                self._maps.pop(key, None)
                node.birth_bdseq = bdseq
                node.mark(True, decoded["timestamp"], "NBIRTH")
                node.synced = False
                self._sync.pop(key, None)
                self._births(key, None, decoded["metrics"], 0.0 if now is None else now)
            elif node is not None and kind == "DBIRTH":
                node.mark_device(device, True, _timestamp(decoded, row.inserted_at), "DBIRTH")
                self._births(key, device, decoded["metrics"], 0.0 if now is None else now)
            elif node is not None and kind == "DDEATH":
                node.mark_device(device, False, _timestamp(decoded, row.inserted_at), "DDEATH")
            elif node is not None and kind == "DDATA" and device not in node.devices:
                node.mark_device(device, True, ms, "hold limit")
            if decoded.get("seq") is not None:
                last_seq = decoded["seq"]
            rows.append(dataclasses.replace(row, inserted_at=ms))
            self.counters[f"held_written_{why}"] += 1
        if why != "at_stop":
            if node is not None:
                if not node.online:
                    node.mark(True, ms, "hold limit")
                if last_seq is not None:
                    node.last_seq = last_seq
            if q is not None:
                if last_seq is not None:
                    q.expected = _next(last_seq)
                q.last_update = now
        self._died.pop(key, None)
        return rows

    def _drop(self, o: Outcome, reason: str, hold: bool = True) -> list[RawRow]:
        """No row (counted by reason). strict_passive, the edge node holding: held instead (unless every host drops it)."""
        if hold and self._holds and reason not in _ALWAYS_DROPPED:
            h = self._holds.get((o.topic.group_id, o.topic.edge_node_id))
            if h is not None:
                h.items.append((o, reason))
                return []
        self.counters["messages_dropped"] += 1
        self.counters[f"dropped_{reason}"] += 1
        logger.debug("[%s] %s: no row (%s)", self._name, o.row.msg_topic, reason)
        return []


def _next(seq: int) -> int:
    return 0 if seq + 1 == 256 else seq + 1


def _timestamp(decoded: dict, default: int) -> int:
    """The payload's timestamp (epoch ms), or ``default`` (the receipt) without one."""
    ts = decoded.get("timestamp")
    return default if ts is None else ts


def _seq_check(node: _Node, seq: int | None) -> bool:
    """SparkplugEdgeNode.handleSeq. Tahu quirk: it counts before comparing, so after a message the checks before it
    dropped, every later one fails until the next NBIRTH."""
    if node.last_seq is None:
        return False
    node.last_seq = 0 if node.last_seq + 1 == 256 else node.last_seq + 1
    return node.last_seq == seq


def _bdseq(decoded: dict) -> int | None:
    """SparkplugUtil.getBdSequenceNumber: the first ``bdSeq`` metric's value (None: no such metric); ValueError
    where Tahu throws (a null metric before it, a null or non-integer value)."""
    for m in decoded["metrics"]:
        if m is None:
            raise ValueError("a null metric")
        if m.get("name") == "bdSeq":
            value = m.get("value")
            if m.get("dataType") not in _BDSEQ_TYPES or not isinstance(value, int):
                raise ValueError(f"bdSeq is {m.get('dataType')} {value!r}")
            return value - (1 << 64) if value >= 1 << 63 else value     # a UInt64 as Java's long
    return None


def _add_metric(maps: dict[str | None, _MetricMap], device: str | None, name: str | None, m: dict) -> bool:
    """HostApplicationMetricMap.addMetric (template members as ``<name>/<member>``); False where Tahu throws."""
    target = maps.get(device)
    if target is None:
        target = maps[device] = _MetricMap()
    code = METRIC_TYPE_CODES.get(m.get("dataType"))
    alias = m.get("alias")
    if alias is not None:
        if name is None:
            return False
        target.alias_to_name[alias] = name
        if code is None:
            return False
        target.types.aliases[alias] = code
    if name is None or code is None:
        return False
    target.types.names[name] = code
    value = m.get("value")
    if code == _TEMPLATE and isinstance(value, dict):
        for member in value["metrics"]:
            if member is None or not _add_metric(maps, device, f"{name}/{member.get('name', 'null')}", member):
                return False
    return True

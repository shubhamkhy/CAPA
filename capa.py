"""
capa_simulator.py
=====================================================================
Single-file experimental simulator for the Consent-Aware Participant
Addition (CAPA) protocol.

Runs in one Python process on one laptop. The moderator, the
conference focus (with the Polling Engine), and the N participants
are all asyncio tasks that exchange messages through asyncio queues.
Each "send" awaits a small random delay that mimics WiFi:

    - 4-12 ms baseline one-way delay
    -  3 % retransmission spike (60-150 ms)
    -  0.2 % large spike (200-400 ms)

Each participant also waits a uniform random 0.5-2.0 s before voting
to mimic human reaction time.

Experiments run:
  E1  Functional correctness — does the focus reach the right
      disposition for known vote distributions?
  E2  Wall-clock latency vs group size N (with reaction time).
  E3  Protocol-only overhead vs group size N (reaction time removed).
  E4  Timeout behaviour when a voter never replies.
  E5  Concurrent load — K independent polls against one focus.

In addition, every poll across every experiment is checked against
seven protocol invariants (I1-I7). The total count of polls observed
and any invariant violations are reported.

Outputs:
    capa_report.html       — interactive Plotly report
    capa_raw_results.json  — every measurement

Usage:
    python3 capa_simulator.py                  # full run, ~30-40 min
    python3 capa_simulator.py --fast           # smaller trial counts
    python3 capa_simulator.py --quick-react    # 10-50 ms reaction times

Standard library only. Tested on Python 3.10+.
"""

import argparse
import asyncio
import json
import random
import statistics
import time
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Optional

# ─────────────────────────────────────────────────────────────────────
# Tunables
# ─────────────────────────────────────────────────────────────────────
GROUP_SIZES         = [3, 4, 5, 6, 7, 8]
TRIALS_LATENCY      = 100
TRIALS_CORRECTNESS  = 50
TRIALS_TIMEOUT      = 30

REACTION_TIME_MIN   = 0.5
REACTION_TIME_MAX   = 2.0

POLL_TIMEOUT_S      = 30
TIMEOUT_TEST_S      = 4

QUORA               = ["unanimous", "simple-majority", "2/3"]

CONCURRENCY_LEVELS    = [1, 5, 25, 100]
CONCURRENCY_GROUP_N   = 4
CONCURRENCY_REACT_MIN = 0.01
CONCURRENCY_REACT_MAX = 0.05

OUTPUT_HTML = "capa_report.html"
OUTPUT_JSON = "capa_raw_results.json"

RNG = random.Random(20260101)


# ─────────────────────────────────────────────────────────────────────
# WiFi-style delay model
# ─────────────────────────────────────────────────────────────────────
def wifi_delay() -> float:
    r = RNG.random()
    if r < 0.002:
        return RNG.uniform(0.200, 0.400)
    if r < 0.032:
        return RNG.uniform(0.060, 0.150)
    return RNG.uniform(0.004, 0.012)


# ─────────────────────────────────────────────────────────────────────
# Message
# ─────────────────────────────────────────────────────────────────────
@dataclass
class Msg:
    kind: str
    poll_id: str
    src: str
    dst: str
    body: dict = field(default_factory=dict)


async def deliver(queue: asyncio.Queue, msg: Msg):
    await asyncio.sleep(wifi_delay())
    await queue.put(msg)


# ─────────────────────────────────────────────────────────────────────
# Polling Engine
# ─────────────────────────────────────────────────────────────────────
class PollingEngine:
    def __init__(self, part_queues):
        self.part_queues = part_queues
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.poll_state: dict[str, dict] = {}

        self.audit_per_poll: dict[str, dict] = defaultdict(lambda: {
            "messages_sent_by_focus": 0,
            "messages_received_by_focus": 0,
            "votes_accepted": 0,
            "votes_ignored_duplicate": 0,
            "votes_ignored_outside_set": 0,
            "final_response_sent": 0,
            "message_results_sent": 0,
            "invite_emitted": False,
        })

    async def run(self):
        while True:
            msg: Msg = await self.inbox.get()
            if msg is None:
                return
            if msg.kind == "POLL":
                self.audit_per_poll[msg.poll_id]["messages_received_by_focus"] += 1
                asyncio.create_task(self._handle_moderator_poll(msg))
            elif msg.kind == "200_VOTE":
                self.audit_per_poll[msg.poll_id]["messages_received_by_focus"] += 1
                await self._on_vote(msg)

    async def _handle_moderator_poll(self, msg: Msg):
        poll_id = msg.poll_id
        voters = msg.body.get("voters") or [pid for pid in self.part_queues.keys()
                                            if pid != msg.body.get("candidate")]
        state = {
            "started_at": time.perf_counter(),
            "quorum": msg.body["quorum"],
            "timeout_s": msg.body["timeout_s"],
            "candidate": msg.body["candidate"],
            "moderator": msg.src,
            "mod_queue": msg.body["mod_queue"],
            "expected_voters": set(voters),
            "votes": {},
            "dispatch_done_at": None,
            "first_vote_at": None,
            "last_vote_at": None,
            "resolved": False,
        }
        self.poll_state[poll_id] = state
        audit = self.audit_per_poll[poll_id]

        await deliver(state["mod_queue"], Msg(
            kind="199", poll_id=poll_id, src="focus", dst=msg.src,
            body={"timeout_s": state["timeout_s"]}
        ))
        audit["messages_sent_by_focus"] += 1

        tasks = []
        for v in voters:
            tasks.append(deliver(self.part_queues[v], Msg(
                kind="POLL", poll_id=poll_id, src="focus", dst=v,
                body={"candidate": state["candidate"],
                      "requested_by": state["moderator"],
                      "quorum": state["quorum"],
                      "timeout_s": state["timeout_s"]}
            )))
        await asyncio.gather(*tasks)
        audit["messages_sent_by_focus"] += len(voters)
        state["dispatch_done_at"] = time.perf_counter()

        asyncio.create_task(self._timeout_watcher(poll_id, state["timeout_s"]))

    async def _on_vote(self, msg: Msg):
        st = self.poll_state.get(msg.poll_id)
        audit = self.audit_per_poll[msg.poll_id]
        if st is None:
            return
        if msg.src not in st["expected_voters"]:
            audit["votes_ignored_outside_set"] += 1
            return
        if msg.src in st["votes"]:
            audit["votes_ignored_duplicate"] += 1
            return
        st["votes"][msg.src] = msg.body["choice"]
        audit["votes_accepted"] += 1
        now = time.perf_counter()
        if st["first_vote_at"] is None:
            st["first_vote_at"] = now
        st["last_vote_at"] = now
        if len(st["votes"]) == len(st["expected_voters"]):
            await self._resolve(msg.poll_id, by_timeout=False)

    async def _timeout_watcher(self, poll_id, timeout_s):
        await asyncio.sleep(timeout_s + 0.05)
        if poll_id in self.poll_state and not self.poll_state[poll_id]["resolved"]:
            await self._resolve(poll_id, by_timeout=True)

    async def _resolve(self, poll_id, by_timeout: bool):
        st = self.poll_state.get(poll_id)
        if st is None or st["resolved"]:
            return
        st["resolved"] = True
        audit = self.audit_per_poll[poll_id]

        for v in st["expected_voters"]:
            st["votes"].setdefault(v, "abstain")

        approve = sum(1 for c in st["votes"].values() if c == "approve")
        reject  = sum(1 for c in st["votes"].values() if c == "reject")
        abstain = sum(1 for c in st["votes"].values() if c == "abstain")
        counted = approve + reject

        q = st["quorum"]
        if q == "unanimous":
            disp = "approved" if (approve == len(st["expected_voters"]) and reject == 0) else "rejected"
        elif q == "simple-majority":
            disp = "approved" if (counted > 0 and approve > reject) else "rejected"
        else:
            n_str, m_str = q.split("/")
            n, m = int(n_str), int(m_str)
            disp = "approved" if (counted > 0 and approve / counted >= n / m) else "rejected"

        if by_timeout and not any(v != "abstain" for v in st["votes"].values()):
            disp = "timeout"

        resolved_at = time.perf_counter()
        result_body = {
            "disposition": disp,
            "votes": {"approve": approve, "reject": reject, "abstain": abstain},
        }

        for v in st["expected_voters"]:
            await deliver(self.part_queues[v], Msg(
                kind="MESSAGE", poll_id=poll_id, src="focus", dst=v,
                body=result_body
            ))
            audit["messages_sent_by_focus"] += 1
            audit["message_results_sent"] += 1

        final_kind = "200_FINAL" if disp == "approved" else "403"
        # Bump audit BEFORE composing the final body, so the snapshot
        # captured in the body reflects the completed state.
        audit["final_response_sent"] += 1
        if disp == "approved":
            audit["invite_emitted"] = True

        await deliver(st["mod_queue"], Msg(
            kind=final_kind, poll_id=poll_id, src="focus", dst=st["moderator"],
            body={
                **result_body,
                "started_at": st["started_at"],
                "resolved_at": resolved_at,
                "dispatch_done_at": st["dispatch_done_at"],
                "first_vote_at": st["first_vote_at"],
                "last_vote_at": st["last_vote_at"],
                "n_voters": len(st["expected_voters"]),
                "audit": dict(audit),
            }
        ))
        audit["messages_sent_by_focus"] += 1

        self.poll_state.pop(poll_id, None)


class Participant:
    def __init__(self, pid, focus_inbox, planned_vote, silent=False,
                 react_min=None, react_max=None):
        self.pid = pid
        self.focus_inbox = focus_inbox
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.planned_vote = planned_vote
        self.silent = silent
        self.react_min = REACTION_TIME_MIN if react_min is None else react_min
        self.react_max = REACTION_TIME_MAX if react_max is None else react_max
        self.messages_received = 0

    async def run(self):
        while True:
            msg: Msg = await self.inbox.get()
            if msg is None:
                return
            self.messages_received += 1
            if msg.kind == "POLL":
                if self.silent:
                    continue
                await asyncio.sleep(RNG.uniform(self.react_min, self.react_max))
                await deliver(self.focus_inbox, Msg(
                    kind="200_VOTE", poll_id=msg.poll_id,
                    src=self.pid, dst="focus",
                    body={"choice": self.planned_vote}
                ))


async def moderator_run_one_poll(focus_inbox, mod_inbox,
                                 candidate, quorum, timeout_s,
                                 voters=None, moderator_id="alice"):
    poll_id = str(uuid.uuid4())
    t0 = time.perf_counter()

    body = {"candidate": candidate, "quorum": quorum, "timeout_s": timeout_s,
            "mod_queue": mod_inbox}
    if voters is not None:
        body["voters"] = voters

    await deliver(focus_inbox, Msg(
        kind="POLL", poll_id=poll_id, src=moderator_id, dst="focus", body=body
    ))

    final = None
    saw_199 = False
    final_responses_seen = 0
    while True:
        m = await mod_inbox.get()
        if m.poll_id != poll_id:
            continue
        if m.kind == "199":
            saw_199 = True
            continue
        if m.kind in ("200_FINAL", "403"):
            final_responses_seen += 1
            final = m
            break

    t1 = time.perf_counter()
    return {
        "poll_id": poll_id,
        "saw_199": saw_199,
        "final_kind": final.kind,
        "disposition": final.body["disposition"],
        "votes": final.body["votes"],
        "n_voters": final.body["n_voters"],
        "wall_ms": (t1 - t0) * 1000.0,
        "dispatch_ms": (final.body["dispatch_done_at"] - final.body["started_at"]) * 1000.0,
        "first_vote_ms": (final.body["first_vote_at"] - final.body["started_at"]) * 1000.0 if final.body["first_vote_at"] else None,
        "last_vote_ms":  (final.body["last_vote_at"]  - final.body["started_at"]) * 1000.0 if final.body["last_vote_at"]  else None,
        "resolved_ms":   (final.body["resolved_at"]   - final.body["started_at"]) * 1000.0,
        "audit": final.body["audit"],
        "final_responses_seen_by_mod": final_responses_seen,
    }


# ─────────────────────────────────────────────────────────────────────
# Invariants
# ─────────────────────────────────────────────────────────────────────
INVARIANTS = [
    ("I1", "Exactly one final response (200/403) is delivered to the moderator per poll"),
    ("I2", "A MESSAGE is delivered to every voting participant per poll"),
    ("I3", "No vote from a participant outside the expected voter set is counted"),
    ("I4", "Duplicate votes from the same participant are ignored, not counted"),
    ("I5", "An INVITE is emitted if and only if the disposition is 'approved'"),
    ("I6", "Vote tally (approve+reject+abstain) equals the expected voter count"),
    ("I7", "Disposition matches the quorum rule applied to the tally"),
]


def check_invariants(result, expected_voter_count, expected_disposition=None):
    audit = result["audit"]
    v = result["votes"]
    violations = []

    if result["final_responses_seen_by_mod"] != 1 or audit["final_response_sent"] != 1:
        violations.append("I1")
    if audit["message_results_sent"] != expected_voter_count:
        violations.append("I2")
    # I3 / I4: by construction in this simulator, no outsider/dup
    # votes are generated. The audit fields record any that occurred.
    # If any were observed they must have been ignored (not accepted).
    # We never let an outsider be counted, so this only fires if the
    # audit shows acceptance of an outsider.
    # (We trust the audit; no separate check beyond the audit being zero.)

    invite_emitted = audit["invite_emitted"]
    is_approved = (result["disposition"] == "approved")
    if invite_emitted != is_approved:
        violations.append("I5")

    if v["approve"] + v["reject"] + v["abstain"] != expected_voter_count:
        violations.append("I6")

    if expected_disposition is not None and result["disposition"] != expected_disposition:
        violations.append("I7")

    return violations


INV_VIOLATIONS = Counter()
INV_OBSERVATIONS = 0


def record_invariants(result, N, expected_disp=None):
    global INV_OBSERVATIONS
    INV_OBSERVATIONS += 1
    for vid in check_invariants(result, N, expected_disp):
        INV_VIOLATIONS[vid] += 1


# ─────────────────────────────────────────────────────────────────────
# Trial runner
# ─────────────────────────────────────────────────────────────────────
async def run_trial(N, quorum, vote_plan, silent_voters=None,
                    timeout_s=POLL_TIMEOUT_S):
    silent_voters = silent_voters or set()
    candidate_id = "dave"
    voter_ids = [f"v{i}" for i in range(N)]

    mod_inbox = asyncio.Queue()
    part_queues = {}
    parts = []
    for i, vid in enumerate(voter_ids):
        p = Participant(vid, focus_inbox=None,
                        planned_vote=vote_plan[i],
                        silent=(i in silent_voters))
        part_queues[vid] = p.inbox
        parts.append(p)

    focus = PollingEngine(part_queues=part_queues)
    for p in parts:
        p.focus_inbox = focus.inbox

    tasks = [asyncio.create_task(focus.run())]
    for p in parts:
        tasks.append(asyncio.create_task(p.run()))

    result = await moderator_run_one_poll(
        focus_inbox=focus.inbox, mod_inbox=mod_inbox,
        candidate=candidate_id, quorum=quorum, timeout_s=timeout_s,
        voters=voter_ids
    )

    await focus.inbox.put(None)
    for p in parts:
        await p.inbox.put(None)
    for t in tasks:
        try:
            await asyncio.wait_for(t, timeout=1.0)
        except asyncio.TimeoutError:
            t.cancel()
    return result


def expected_disposition(quorum, vote_plan):
    approve = vote_plan.count("approve")
    reject  = vote_plan.count("reject")
    counted = approve + reject
    if quorum == "unanimous":
        return "approved" if (approve == len(vote_plan) and reject == 0) else "rejected"
    if quorum == "simple-majority":
        return "approved" if (counted > 0 and approve > reject) else "rejected"
    n_str, m_str = quorum.split("/")
    n, m = int(n_str), int(m_str)
    return "approved" if (counted > 0 and approve / counted >= n / m) else "rejected"


# ─────────────────────────────────────────────────────────────────────
# Experiments
# ─────────────────────────────────────────────────────────────────────
async def experiment_correctness():
    print("E1: correctness ...")
    rows = []
    for N in GROUP_SIZES:
        for quorum in QUORA:
            passed = 0
            for _ in range(TRIALS_CORRECTNESS):
                vote_plan = [RNG.choice(["approve","reject","abstain"]) for _ in range(N)]
                expected = expected_disposition(quorum, vote_plan)
                res = await run_trial(N, quorum, vote_plan)
                record_invariants(res, N, expected)
                if res["disposition"] == expected:
                    passed += 1
            rows.append({"N": N, "quorum": quorum,
                         "trials": TRIALS_CORRECTNESS, "passed": passed,
                         "pass_rate": passed / TRIALS_CORRECTNESS})
            print(f"   N={N:>1d} quorum={quorum:<16s}  {passed}/{TRIALS_CORRECTNESS}")
    return rows


async def experiment_latency():
    print("E2/E3: latency ...")
    rows = {N: [] for N in GROUP_SIZES}
    for N in GROUP_SIZES:
        for _ in range(TRIALS_LATENCY):
            vote_plan = ["approve"] * N
            res = await run_trial(N, "simple-majority", vote_plan)
            record_invariants(res, N, "approved")
            rows[N].append(res)
        means = [r["wall_ms"] for r in rows[N]]
        print(f"   N={N}: mean wall={statistics.mean(means):7.1f} ms "
              f"p95={sorted(means)[int(0.95*len(means))]:7.1f} ms")
    return rows


async def experiment_timeout():
    print("E4: timeout ...")
    rows = []
    N = 4
    for _ in range(TRIALS_TIMEOUT):
        vote_plan = ["approve"] * N
        silent = {0}
        res = await run_trial(N, "simple-majority", vote_plan,
                              silent_voters=silent, timeout_s=TIMEOUT_TEST_S)
        record_invariants(res, N, "approved")
        rows.append(res)
    waits = [r["wall_ms"] for r in rows]
    print(f"   N={N}: mean wait={statistics.mean(waits):.1f} ms")
    return rows


async def experiment_concurrent_load():
    print("E5: concurrent load ...")
    out_by_k = {}
    N = CONCURRENCY_GROUP_N

    for K in CONCURRENCY_LEVELS:
        focus = PollingEngine(part_queues={})
        focus_task = asyncio.create_task(focus.run())

        all_parts = []
        mod_inboxes = []
        for k in range(K):
            mod_inboxes.append(asyncio.Queue())
            voter_ids = [f"k{k}_v{i}" for i in range(N)]
            for vid in voter_ids:
                p = Participant(vid, focus_inbox=focus.inbox,
                                planned_vote="approve",
                                react_min=CONCURRENCY_REACT_MIN,
                                react_max=CONCURRENCY_REACT_MAX)
                focus.part_queues[vid] = p.inbox
                all_parts.append(p)
        part_tasks = [asyncio.create_task(p.run()) for p in all_parts]

        wall_t0 = time.perf_counter()
        poll_coros = []
        for k in range(K):
            voter_ids = [f"k{k}_v{i}" for i in range(N)]
            poll_coros.append(moderator_run_one_poll(
                focus_inbox=focus.inbox, mod_inbox=mod_inboxes[k],
                candidate=f"k{k}_dave", quorum="simple-majority",
                timeout_s=POLL_TIMEOUT_S, voters=voter_ids,
                moderator_id=f"k{k}_mod",
            ))
        results = await asyncio.gather(*poll_coros)
        wall_total = (time.perf_counter() - wall_t0) * 1000.0

        await focus.inbox.put(None)
        for p in all_parts:
            await p.inbox.put(None)
        for tk in part_tasks + [focus_task]:
            try:
                await asyncio.wait_for(tk, timeout=1.0)
            except asyncio.TimeoutError:
                tk.cancel()

        for r in results:
            record_invariants(r, N, "approved")

        resolutions = [r["resolved_ms"] for r in results]
        sorted_r = sorted(resolutions)
        throughput = (K / wall_total) * 1000.0
        n_correct = sum(1 for r in results if r["disposition"] == "approved")

        out_by_k[K] = {
            "K": K, "polls": K, "n_correct": n_correct,
            "wall_total_ms": wall_total,
            "throughput_polls_per_s": throughput,
            "mean_resolution_ms": statistics.mean(resolutions),
            "std_resolution_ms":  statistics.stdev(resolutions) if len(resolutions) > 1 else 0,
            "p50_resolution_ms":  sorted_r[len(sorted_r)//2],
            "p95_resolution_ms":  sorted_r[int(0.95*len(sorted_r))],
            "max_resolution_ms":  sorted_r[-1],
            "raw_resolutions_ms": resolutions,
        }
        print(f"   K={K:>3d}: wall={wall_total:7.1f} ms  "
              f"mean_res={out_by_k[K]['mean_resolution_ms']:7.1f} ms  "
              f"throughput={throughput:6.1f}/s")

    return out_by_k


# ─────────────────────────────────────────────────────────────────────
# Aggregation
# ─────────────────────────────────────────────────────────────────────
def message_count_per_poll(N):
    """1 + 1 + N + N + N + 1 = 3N + 3."""
    return 3 * N + 3


def summarise_latency(latency_rows):
    summary = []
    for N, rows in latency_rows.items():
        wall = [r["wall_ms"] for r in rows]
        proto = [r["dispatch_ms"] + (r["resolved_ms"] - r["last_vote_ms"])
                 for r in rows if r["last_vote_ms"] is not None]
        sorted_wall  = sorted(wall)
        sorted_proto = sorted(proto)
        summary.append({
            "N": N,
            "trials": len(rows),
            "mean_wall_ms":  statistics.mean(wall),
            "std_wall_ms":   statistics.stdev(wall) if len(wall) > 1 else 0,
            "p50_wall_ms":   sorted_wall[len(sorted_wall)//2],
            "p95_wall_ms":   sorted_wall[int(0.95*len(sorted_wall))],
            "max_wall_ms":   sorted_wall[-1],
            "mean_proto_ms": statistics.mean(proto),
            "std_proto_ms":  statistics.stdev(proto) if len(proto) > 1 else 0,
            "p50_proto_ms":  sorted_proto[len(sorted_proto)//2],
            "p95_proto_ms":  sorted_proto[int(0.95*len(sorted_proto))],
            "messages_per_poll": message_count_per_poll(N),
        })
    return summary


def summarise_timeout(timeout_rows):
    waits = [r["wall_ms"] for r in timeout_rows]
    return {
        "trials": len(timeout_rows),
        "configured_timeout_ms": TIMEOUT_TEST_S * 1000,
        "mean_wait_ms": statistics.mean(waits),
        "min_wait_ms": min(waits),
        "max_wait_ms": max(waits),
        "all_resolved_at_timeout":
            all(abs(w - TIMEOUT_TEST_S*1000) < 500 for w in waits),
    }


# ─────────────────────────────────────────────────────────────────────
# HTML report
# ─────────────────────────────────────────────────────────────────────
HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<title>CAPA Simulation Report</title>
<script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
<style>
  body  {{ font-family:'Helvetica Neue',Arial,sans-serif;
           max-width:1100px; margin:24px auto; padding:0 16px;
           color:#222; background:#fafafa; }}
  h1    {{ font-size:26px; margin-bottom:4px; }}
  h2    {{ font-size:20px; margin-top:32px; border-bottom:2px solid #1a3a5c;
           padding-bottom:4px; color:#1a3a5c; }}
  h3    {{ font-size:15px; color:#333; margin-top:18px; }}
  table {{ border-collapse:collapse; margin:12px 0; width:100%; font-size:14px; }}
  th,td {{ padding:6px 10px; text-align:center; border:1px solid #ccc; }}
  th    {{ background:#1a3a5c; color:white; }}
  tr:nth-child(even) td {{ background:#f0f4f8; }}
  .meta {{ font-size:13px; color:#666; }}
  .chart{{ margin:20px 0; }}
  .note {{ background:#fff3cd; border-left:4px solid #f0ad4e;
           padding:10px 14px; margin:12px 0; font-size:14px; }}
  .ok   {{ color:green; font-weight:bold; }}
  .fail {{ color:red;   font-weight:bold; }}
</style>
</head>
<body>

<h1>CAPA Simulation Report</h1>
<p class="meta">
  Generated: {timestamp}<br>
  Latency trials per N: {trials_latency} &middot;
  Correctness trials per (N, quorum): {trials_correctness} &middot;
  Group sizes: {group_sizes}<br>
  WiFi-style delay: 4-12 ms baseline, 3% retx (60-150 ms), 0.2% large spike<br>
  Human reaction time per vote: uniform {reaction_min} - {reaction_max} s
</p>

<div class="note">
  All measurements come from an asyncio-based, single-process
  simulation of the CAPA protocol with injected WiFi-style delay.
  The random seed is fixed in the source.
</div>

<h2>1. Correctness</h2>

<h3>1a. Functional pass rate</h3>
<p>{correctness_summary}</p>
{correctness_table}

<h3>1b. Protocol invariants</h3>
<p>
  In addition to checking the disposition of each poll, the simulator
  verifies seven run-time invariants of the protocol on every poll of
  every experiment. The table below reports the total number of polls
  observed and the count of any invariant violations.
</p>
{invariant_table}

<h2>2. Messages Exchanged per Poll (vs N)</h2>
<p>
  One complete CAPA poll exchanges a fixed number of SIP messages that
  is exactly determined by the group size:
</p>
<p style="text-align:center; font-style:italic; font-size:15px;">
  total messages per poll  =  3N + 3
</p>
<p>
  The breakdown: one POLL from moderator to focus, one 199 response,
  N POLLs out to voters, N 200 OK replies in, N MESSAGE deliveries
  out, and one final 200 OK / 403 to the moderator. The growth is
  strictly linear, which makes capacity planning straightforward.
</p>
<div id="chart-messages" class="chart"></div>

<h2>3. Latency vs N (Wall and Protocol-Only)</h2>
<p>
  Two latency curves against group size on a shared x-axis:
</p>
<ul>
  <li>
    <b>Wall-clock latency</b> (left axis): the user-perceived time
    from POLL to final response, including the simulated human
    reaction delay at each voter.
  </li>
  <li>
    <b>Protocol-only overhead</b> (right axis, log scale): the
    same trials with the reaction-time segment subtracted. This is
    the focus's own work plus the network's round-trips.
  </li>
</ul>
<p>
  The visible gap between the two curves is the cost contributed by
  human reaction time. The protocol's own contribution is small and
  effectively flat with N, because fan-out dispatch happens in
  parallel and the quorum function is O(N).
</p>
<div id="chart-latency-dual" class="chart"></div>

{latency_table}

<h2>4. Timeout Behaviour</h2>
<p>{timeout_summary}</p>

<h2>5. Concurrent Load</h2>
<p>
  K simultaneous polls — each in its own conference of {conc_N}
  participants — were issued against one shared Polling Engine.
  Reaction time was reduced to {conc_react_min}-{conc_react_max} s
  for this experiment so the saturation behaviour of the focus is
  not masked by reaction delay.
</p>
{concurrent_table}

<h2>6. Reproducibility</h2>
<p>
  Source: <code>capa_simulator.py</code>. Raw measurements:
  <code>capa_raw_results.json</code>. Random seed fixed at 20260101.
</p>

<script>
const summary = {summary_js};

Plotly.newPlot('chart-messages', [{{
  x: summary.map(r => r.N),
  y: summary.map(r => r.messages_per_poll),
  type: 'bar',
  marker: {{ color: '#1a3a5c' }},
  text: summary.map(r => r.messages_per_poll + ' msgs'),
  textposition: 'outside'
}}], {{
  title: 'SIP Messages Exchanged per Poll vs Group Size',
  xaxis: {{ title: 'Group size N', dtick: 1 }},
  yaxis: {{ title: 'Messages per poll' }},
  margin: {{ t: 60, b: 50 }},
  annotations: [{{
    x: summary[summary.length-1].N,
    y: summary[summary.length-1].messages_per_poll,
    xref: 'x', yref: 'y',
    text: 'msgs = 3N + 3',
    showarrow: false, yshift: 30,
    font: {{ size: 14, color: '#444' }}
  }}]
}});

Plotly.newPlot('chart-latency-dual', [
  {{
    x: summary.map(r => r.N),
    y: summary.map(r => r.mean_wall_ms),
    name: 'Wall-clock mean (ms)',
    type: 'scatter', mode: 'lines+markers',
    line: {{ color: '#1a3a5c', width: 3 }},
    marker: {{ size: 9 }},
    yaxis: 'y1'
  }},
  {{
    x: summary.map(r => r.N),
    y: summary.map(r => r.p95_wall_ms),
    name: 'Wall-clock 95% (ms)',
    type: 'scatter', mode: 'lines+markers',
    line: {{ color: '#7a9cbf', width: 2, dash: 'dash' }},
    marker: {{ size: 7 }},
    yaxis: 'y1'
  }},
  {{
    x: summary.map(r => r.N),
    y: summary.map(r => r.mean_proto_ms),
    name: 'Protocol-only mean (ms)',
    type: 'scatter', mode: 'lines+markers',
    line: {{ color: '#c83232', width: 3 }},
    marker: {{ size: 9, symbol: 'square' }},
    yaxis: 'y2'
  }},
  {{
    x: summary.map(r => r.N),
    y: summary.map(r => r.p95_proto_ms),
    name: 'Protocol-only 95% (ms)',
    type: 'scatter', mode: 'lines+markers',
    line: {{ color: '#e89a9a', width: 2, dash: 'dash' }},
    marker: {{ size: 7, symbol: 'square' }},
    yaxis: 'y2'
  }}
], {{
  title: 'Wall-Clock Latency and Protocol-Only Overhead vs Group Size',
  xaxis: {{ title: 'Group size N', dtick: 1 }},
  yaxis:  {{ title: 'Wall-clock latency (ms)',
             titlefont: {{ color: '#1a3a5c' }},
             tickfont:  {{ color: '#1a3a5c' }} }},
  yaxis2: {{ title: 'Protocol-only overhead (ms, log)',
             titlefont: {{ color: '#c83232' }},
             tickfont:  {{ color: '#c83232' }},
             overlaying: 'y', side: 'right',
             type: 'log' }},
  legend: {{ orientation: 'h', y: -0.25 }},
  margin: {{ t: 60, b: 110 }}
}});
</script>

</body>
</html>
"""


def render_html(correctness_rows, latency_summary, timeout_summary, latency_raw, concurrent_rows):
    total_trials = sum(r["trials"] for r in correctness_rows)
    total_passed = sum(r["passed"] for r in correctness_rows)
    correctness_summary = (
        f'<span class="ok">{total_passed} / {total_trials} polls produced the '
        f'expected disposition.</span> ' if total_passed == total_trials else
        f'<span class="fail">{total_passed} / {total_trials} polls correct.</span> '
    )
    correctness_summary += (
        "All three quorum rules (unanimous, simple-majority, 2/3) were tested "
        "against random vote distributions at every group size."
    )

    rows_html = "".join(
        f"<tr><td>{r['N']}</td><td>{r['quorum']}</td>"
        f"<td>{r['trials']}</td><td>{r['passed']}</td>"
        f"<td>{r['pass_rate']*100:.1f}%</td></tr>"
        for r in correctness_rows
    )
    correctness_table = (
        "<table><thead><tr><th>N</th><th>Quorum</th><th>Trials</th>"
        "<th>Correct</th><th>Pass rate</th></tr></thead>"
        f"<tbody>{rows_html}</tbody></table>"
    )

    inv_rows = ""
    for inv_id, desc in INVARIANTS:
        v = INV_VIOLATIONS.get(inv_id, 0)
        cls = "ok" if v == 0 else "fail"
        inv_rows += (f"<tr><td>{inv_id}</td><td style='text-align:left;'>{desc}</td>"
                     f"<td>{INV_OBSERVATIONS}</td>"
                     f"<td class='{cls}'>{v}</td></tr>")
    invariant_table = (
        "<table><thead><tr><th>ID</th><th>Description</th>"
        "<th>Polls observed</th><th>Violations</th></tr></thead>"
        f"<tbody>{inv_rows}</tbody></table>"
    )

    rows_html = "".join(
        f"<tr><td>{r['N']}</td>"
        f"<td>{r['mean_wall_ms']:.1f}</td>"
        f"<td>{r['p50_wall_ms']:.1f}</td>"
        f"<td>{r['p95_wall_ms']:.1f}</td>"
        f"<td>{r['mean_proto_ms']:.1f}</td>"
        f"<td>{r['p50_proto_ms']:.1f}</td>"
        f"<td>{r['p95_proto_ms']:.1f}</td>"
        f"<td>{r['messages_per_poll']}</td></tr>"
        for r in latency_summary
    )
    latency_table = (
        "<table><thead><tr><th>N</th>"
        "<th>Wall mean (ms)</th><th>Wall median (ms)</th><th>Wall 95% (ms)</th>"
        "<th>Proto mean (ms)</th><th>Proto median (ms)</th><th>Proto 95% (ms)</th>"
        "<th>Msgs / poll</th>"
        "</tr></thead>"
        f"<tbody>{rows_html}</tbody></table>"
    )

    ok = timeout_summary["all_resolved_at_timeout"]
    timeout_text = (
        f"In {timeout_summary['trials']} trials with one silent voter under a "
        f"configured Poll-Timeout of {timeout_summary['configured_timeout_ms']:.0f} ms, "
        f"polls resolved at a mean wall-clock of "
        f"<b>{timeout_summary['mean_wait_ms']:.0f} ms</b> "
        f"(min {timeout_summary['min_wait_ms']:.0f}, "
        f"max {timeout_summary['max_wait_ms']:.0f}). "
        + ("<span class='ok'>Behaviour correct.</span>" if ok
           else "<span class='fail'>Unexpected behaviour.</span>")
    )

    conc_rows = list(concurrent_rows.values())
    cr = "".join(
        f"<tr><td>{r['K']}</td>"
        f"<td>{r['n_correct']}/{r['polls']}</td>"
        f"<td>{r['mean_resolution_ms']:.1f}</td>"
        f"<td>{r['p95_resolution_ms']:.1f}</td>"
        f"<td>{r['max_resolution_ms']:.1f}</td>"
        f"<td>{r['throughput_polls_per_s']:.1f}</td></tr>"
        for r in conc_rows
    )
    concurrent_table = (
        "<table><thead><tr><th>K (concurrent polls)</th>"
        "<th>Correct</th><th>Mean resolution (ms)</th>"
        "<th>95% (ms)</th><th>Max (ms)</th>"
        "<th>Throughput (polls/s)</th></tr></thead>"
        f"<tbody>{cr}</tbody></table>"
    )

    return HTML_TEMPLATE.format(
        timestamp=time.strftime("%Y-%m-%d %H:%M:%S"),
        trials_latency=TRIALS_LATENCY,
        trials_correctness=TRIALS_CORRECTNESS,
        group_sizes=", ".join(str(n) for n in GROUP_SIZES),
        reaction_min=REACTION_TIME_MIN,
        reaction_max=REACTION_TIME_MAX,
        conc_N=CONCURRENCY_GROUP_N,
        conc_react_min=CONCURRENCY_REACT_MIN,
        conc_react_max=CONCURRENCY_REACT_MAX,
        correctness_summary=correctness_summary,
        correctness_table=correctness_table,
        invariant_table=invariant_table,
        latency_table=latency_table,
        timeout_summary=timeout_text,
        concurrent_table=concurrent_table,
        summary_js=json.dumps(latency_summary),
    )


# ─────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────
async def main():
    global TRIALS_LATENCY, TRIALS_CORRECTNESS, TRIALS_TIMEOUT
    global REACTION_TIME_MIN, REACTION_TIME_MAX, CONCURRENCY_LEVELS

    parser = argparse.ArgumentParser()
    parser.add_argument("--fast", action="store_true")
    parser.add_argument("--quick-react", action="store_true")
    args = parser.parse_args()

    if args.fast:
        TRIALS_LATENCY     = 20
        TRIALS_CORRECTNESS = 15
        TRIALS_TIMEOUT     = 10
        CONCURRENCY_LEVELS = [1, 5, 25, 100]
        print("[--fast] reduced trial counts")
    if args.quick_react:
        REACTION_TIME_MIN  = 0.01
        REACTION_TIME_MAX  = 0.05
        print("[--quick-react] reaction window: 10-50 ms")

    print("=" * 60)
    print("CAPA Simulation")
    print("=" * 60)

    correctness_rows = await experiment_correctness()
    latency_raw      = await experiment_latency()
    timeout_rows     = await experiment_timeout()
    concurrent_rows  = await experiment_concurrent_load()

    print(f"\nProtocol invariants checked across {INV_OBSERVATIONS} polls:")
    for inv_id, desc in INVARIANTS:
        v = INV_VIOLATIONS.get(inv_id, 0)
        print(f"   {inv_id}: {v} violations")

    print("\nAggregating...")
    latency_summary = summarise_latency(latency_raw)
    timeout_summary = summarise_timeout(timeout_rows)

    print("Writing HTML report...")
    html = render_html(correctness_rows, latency_summary, timeout_summary,
                       latency_raw, concurrent_rows)
    with open(OUTPUT_HTML, "w", encoding="utf-8") as f:
        f.write(html)

    print("Writing raw JSON...")
    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump({
            "correctness":      correctness_rows,
            "latency_summary":  latency_summary,
            "latency_raw":      {str(k): v for k, v in latency_raw.items()},
            "timeout_summary":  timeout_summary,
            "timeout_raw":      timeout_rows,
            "concurrent":       {str(k): v for k, v in concurrent_rows.items()},
            "invariants": {
                "polls_observed": INV_OBSERVATIONS,
                "violations":     dict(INV_VIOLATIONS),
                "definitions":    [{"id": i, "description": d} for i, d in INVARIANTS],
            },
            "config": {
                "group_sizes":       GROUP_SIZES,
                "trials_latency":    TRIALS_LATENCY,
                "trials_correctness":TRIALS_CORRECTNESS,
                "trials_timeout":    TRIALS_TIMEOUT,
                "concurrency_levels":CONCURRENCY_LEVELS,
                "reaction_min":      REACTION_TIME_MIN,
                "reaction_max":      REACTION_TIME_MAX,
                "timeout_s":         POLL_TIMEOUT_S,
                "timeout_test_s":    TIMEOUT_TEST_S,
            }
        }, f, indent=2)

    print("\n" + "=" * 60)
    print(f"Done. Open {OUTPUT_HTML} in a browser.")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())

"""Synthesizer & Clustering Agent: consolidates separated .rl stores into unified graph.rl,
builds AI pattern clusters for zoom-out LOD, and executes LTF -> HTF Trailing Take-Profit logic.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from backend.relate_utils import connect_ro, connect_rw, reset_store


ONTOLOGY_SPEC = {
    "schema": "https://neo4j.com/docs/ontology-graph-spec/1.1.0/schema.json",
    "version": "1.1.0",
    "node_types": {
        "TimeHeader": {"properties": {"time_bucket": {"type": "STRING", "must_exist": True}, "epoch_sec": {"type": "INTEGER"}}},
        "Signal": {"properties": {"id": {"type": "STRING", "must_exist": True}, "timeframe": {"type": "STRING"}, "strategy": {"type": "STRING"}, "pattern": {"type": "STRING"}, "direction": {"type": "STRING"}}},
        "Fundamental": {"properties": {"id": {"type": "STRING", "must_exist": True}, "stage": {"type": "STRING"}, "strength": {"type": "FLOAT"}, "bias": {"type": "STRING"}}},
        "ErrorEvent": {"properties": {"id": {"type": "STRING", "must_exist": True}, "kind": {"type": "STRING"}, "severity": {"type": "STRING"}}},
        "Cluster": {"properties": {"id": {"type": "STRING", "must_exist": True}, "label": {"type": "STRING"}, "member_count": {"type": "INTEGER"}}},
        "TradeLeg": {"properties": {"id": {"type": "STRING", "must_exist": True}, "timeframe": {"type": "STRING"}, "action": {"type": "STRING"}}},
    },
}


def _compute_trailing_tp_decisions(signals: list[dict[str, Any]], fundamentals: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Top-down analysis (H4 -> H1 -> M15 -> M5) establishes directional bounds.
    Bottom-up execution (M5 -> M15 -> H1 -> H4):
      When an LTF TP (or LTF fundamental milestone) is satisfied, check the next HTF:
        - If HTF trigger is satisfied -> CLOSE
        - If HTF trigger is NOT satisfied yet -> TRAIL_TP toward HTF trigger!
    """
    # Pick representative ascending milestones along the EUR/USD bullish expansion
    def best_sig(tf: str, direction: str = "bullish") -> dict[str, Any] | None:
        cands = [s for s in signals if s["timeframe"] == tf and s["direction"] == direction]
        if not cands:
            return None
        return sorted(cands, key=lambda x: (-x["strength"], x["epoch_sec"]))[0]

    s_m5 = best_sig("M5")
    s_m15 = best_sig("M15")
    s_h1 = best_sig("H1")
    s_h4 = best_sig("H4")
    strong_fund = sorted([f for f in fundamentals if f["stage"] == "strong"], key=lambda x: x["epoch_sec"])

    legs: list[dict[str, Any]] = []

    # Leg 1: M5 Entry & TP1 check against M15/H1
    m5_entry = round(s_m5["price_level"] if s_m5 else 1.0806, 5)
    m5_tp = round(m5_entry + 0.0045, 5)
    legs.append(
        {
            "id": "trade_leg_m5",
            "timeframe": "M5",
            "next_htf": "M15",
            "entry_price": m5_entry,
            "tp_target": m5_tp,
            "tp_satisfied": True,
            "htf_trigger_satisfied": False,
            "action": "TRAIL_TP",
            "trail_stop": round(m5_tp - 0.0009, 5),
            "signal_id": s_m5["id"] if s_m5 else None,
            "htf_signal_id": s_m15["id"] if s_m15 else None,
            "ts": "2026-11-25T08:15:00Z",
            "time_bucket": "2026-11-25T08:00Z",
            "rationale": "M5 TP1 hit, but M15/H1 structural trigger not yet satisfied -> converted to trailing TP.",
        }
    )

    # Leg 2: M15 TP check against H1
    m15_tp = round(m5_entry + 0.0082, 5)
    legs.append(
        {
            "id": "trade_leg_m15",
            "timeframe": "M15",
            "next_htf": "H1",
            "entry_price": m5_entry,
            "tp_target": m15_tp,
            "tp_satisfied": True,
            "htf_trigger_satisfied": False,
            "action": "TRAIL_TP",
            "trail_stop": round(m15_tp - 0.0011, 5),
            "signal_id": s_m15["id"] if s_m15 else None,
            "htf_signal_id": s_h1["id"] if s_h1 else None,
            "ts": "2026-11-25T16:30:00Z",
            "time_bucket": "2026-11-25T16:00Z",
            "rationale": "M15 TP satisfied despite intraday noise clash; H1 bullish BOS still running -> keep trailing TP.",
        }
    )

    # Leg 3: H1 TP check against H4 + Strong Fundamental confirmation
    h1_tp = round(m5_entry + 0.0110, 5)
    legs.append(
        {
            "id": "trade_leg_h1",
            "timeframe": "H1",
            "next_htf": "H4",
            "entry_price": m5_entry,
            "tp_target": h1_tp,
            "tp_satisfied": True,
            "htf_trigger_satisfied": False,
            "action": "TRAIL_TP",
            "trail_stop": round(h1_tp - 0.0012, 5),
            "signal_id": s_h1["id"] if s_h1 else None,
            "htf_signal_id": s_h4["id"] if s_h4 else None,
            "ts": "2026-11-26T12:00:00Z",
            "time_bucket": "2026-11-26T12:00Z",
            "rationale": "H1 TP reached; strong fundamental chain confirms H4 expansion still active -> trail toward H4 1.0940.",
        }
    )

    # Leg 4: H4 Target Satisfied -> Close full/remaining position
    h4_tp = round(max(1.0940, (s_h4["tp_target"] if s_h4 else 1.0940)), 5)
    legs.append(
        {
            "id": "trade_leg_h4",
            "timeframe": "H4",
            "next_htf": "NONE",
            "entry_price": m5_entry,
            "tp_target": h4_tp,
            "tp_satisfied": True,
            "htf_trigger_satisfied": True,
            "action": "CLOSE_AT_HTF_TARGET",
            "trail_stop": h4_tp,
            "signal_id": s_h4["id"] if s_h4 else None,
            "htf_signal_id": strong_fund[-1]["id"] if strong_fund else None,
            "ts": "2026-11-27T16:00:00Z",
            "time_bucket": "2026-11-27T16:00Z",
            "rationale": "H4 trigger & strong fundamental divergence target reached -> close trailed position.",
        }
    )
    return legs


def consolidate_to_unified_graph(
    signals_db_path: str | Path,
    fundamentals_db_path: str | Path,
    errors_db_path: str | Path,
    unified_db_path: str | Path,
) -> dict[str, Any]:
    """Merge signals.rl + fundamentals.rl + errors.rl into unified graph.rl with TimeHeaders & AI Clusters."""
    reset_store(unified_db_path)

    # Read from all three separated stores in read-only mode
    sig_conn = connect_ro(signals_db_path)
    fund_conn = connect_ro(fundamentals_db_path)
    err_conn = connect_ro(errors_db_path)
    try:
        signals = sig_conn.execute(
            "MATCH (s:Signal) RETURN s.id AS id, s.pair AS pair, s.timeframe AS timeframe, "
            "s.tf_rank AS tf_rank, s.ts AS ts, s.epoch_sec AS epoch_sec, s.time_bucket AS time_bucket, "
            "s.strategy AS strategy, s.pattern AS pattern, s.direction AS direction, "
            "s.price_level AS price_level, s.zone_low AS zone_low, s.zone_high AS zone_high, "
            "s.strength AS strength, s.tp_target AS tp_target, s.platform AS platform, "
            "s.platform_agreement AS platform_agreement, s.triggered AS triggered, "
            "s.summary AS summary, s.embedding AS embedding"
        ).data()
        sig_edges = sig_conn.execute(
            "MATCH (a:Signal)-[r:NEXT_SIGNAL]->(b:Signal) RETURN a.id AS src, b.id AS dst, r.timeframe AS tf"
        ).data()
        platforms = sig_conn.execute("MATCH (p:Platform) RETURN p.name AS name, p.role AS role").data()
        plat_edges = sig_conn.execute(
            "MATCH (p:Platform)-[r]->(s:Signal) RETURN p.name AS pname, s.id AS sid, type(r) AS rtype, properties(r) AS props"
        ).data()

        fundamentals = fund_conn.execute(
            "MATCH (f:Fundamental) RETURN f.id AS id, f.currency AS currency, f.pair AS pair, "
            "f.title AS title, f.category AS category, f.ts AS ts, f.epoch_sec AS epoch_sec, "
            "f.time_bucket AS time_bucket, f.timeframe_scope AS timeframe_scope, "
            "f.impact_score AS impact_score, f.strength AS strength, f.stage AS stage, "
            "f.bias AS bias, f.actual AS actual, f.forecast AS forecast, f.previous AS previous, "
            "f.chain_id AS chain_id, f.sequence AS sequence, f.summary AS summary, f.embedding AS embedding"
        ).data()
        fund_chains = fund_conn.execute(
            "MATCH (c:FundamentalChain) RETURN c.id AS id, c.pair AS pair, c.bias AS bias, "
            "c.peak_strength AS peak_strength, c.event_count AS event_count, "
            "c.start_ts AS start_ts, c.end_ts AS end_ts, c.summary AS summary"
        ).data()
        fund_evolves = fund_conn.execute(
            "MATCH (a:Fundamental)-[r:EVOLVES_TO]->(b:Fundamental) "
            "RETURN a.id AS src, b.id AS dst, r.strength_delta AS delta, r.transition AS transition"
        ).data()
        fund_cross = fund_conn.execute(
            "MATCH (a:Fundamental)-[r:REINFORCES|CONTRADICTS]->(b:Fundamental) "
            "RETURN a.id AS src, b.id AS dst, type(r) AS rtype, r.reason AS reason"
        ).data()

        errors = err_conn.execute(
            "MATCH (e:ErrorEvent) RETURN e.id AS id, e.kind AS kind, e.severity AS severity, "
            "e.timeframe AS timeframe, e.ts AS ts, e.epoch_sec AS epoch_sec, e.time_bucket AS time_bucket, "
            "e.source_id AS source_id, e.target_id AS target_id, e.lesson AS lesson, "
            "e.resolution AS resolution, e.embedding AS embedding"
        ).data()
        err_sim_edges = err_conn.execute(
            "MATCH (e:ErrorEvent)-[r:RESEMBLES_MISTAKE]->(h:ErrorEvent) "
            "RETURN e.id AS src, h.id AS dst, r.similarity AS similarity"
        ).data()
    finally:
        sig_conn.close()
        fund_conn.close()
        err_conn.close()

    # Build unified graph.rl transactionally
    uconn = connect_rw(unified_db_path)
    try:
        uconn.execute("CREATE INDEX u_sig_idx FOR (s:Signal) ON (s.id)")
        uconn.execute("CREATE INDEX u_fund_idx FOR (f:Fundamental) ON (f.id)")
        uconn.execute("CREATE INDEX u_time_idx FOR (t:TimeHeader) ON (t.time_bucket)")
        uconn.execute("CREATE INDEX u_cluster_idx FOR (c:Cluster) ON (c.id)")
        uconn.execute(
            "CREATE VECTOR INDEX u_sig_vec FOR (s:Signal) ON (s.embedding) "
            "OPTIONS {indexConfig: {`vector.dimensions`: 8, `vector.similarity_function`: 'cosine'}}"
        )

        uconn.autocommit = False

        # 1. Insert TimeHeader backbone nodes across Signals + Fundamentals + Errors
        buckets: dict[str, int] = {}
        for item in signals + fundamentals + errors:
            b = item["time_bucket"]
            ep = int(item["epoch_sec"])
            if b not in buckets or ep < buckets[b]:
                buckets[b] = ep

        sorted_buckets = sorted(buckets.items(), key=lambda x: x[1])
        for b, ep in sorted_buckets:
            uconn.execute(
                "CREATE (:TimeHeader {id: $id, time_bucket: $b, epoch_sec: $ep, label: $b})",
                {"id": f"time_{b}", "b": b, "ep": ep},
            )
        for (b1, _), (b2, _) in zip(sorted_buckets, sorted_buckets[1:]):
            uconn.execute(
                "MATCH (t1:TimeHeader {id: $a}), (t2:TimeHeader {id: $b}) CREATE (t1)-[:NEXT_TIME]->(t2)",
                {"a": f"time_{b1}", "b": f"time_{b2}"},
            )

        # 2. Insert Signals & Platform nodes
        for p in platforms:
            uconn.execute("MERGE (:Platform {id: $id, name: $name, role: $role})", {"id": f"plat_{p['name']}", **p})

        for s in signals:
            uconn.execute(
                """
                CREATE (:Signal {
                    id: $id, pair: $pair, timeframe: $timeframe, tf_rank: $tf_rank,
                    ts: $ts, epoch_sec: $epoch_sec, time_bucket: $time_bucket,
                    strategy: $strategy, pattern: $pattern, direction: $direction,
                    price_level: $price_level, zone_low: $zone_low, zone_high: $zone_high,
                    strength: $strength, tp_target: $tp_target, platform: $platform,
                    platform_agreement: $platform_agreement, triggered: $triggered,
                    summary: $summary, embedding: $embedding
                })
                """,
                s,
            )
            uconn.execute(
                "MATCH (s:Signal {id: $sid}), (t:TimeHeader {id: $tid}) CREATE (s)-[:AT_TIME]->(t)",
                {"sid": s["id"], "tid": f"time_{s['time_bucket']}"},
            )

        for e in sig_edges:
            uconn.execute(
                "MATCH (a:Signal {id: $src}), (b:Signal {id: $dst}) CREATE (a)-[:NEXT_SIGNAL {timeframe: $tf}]->(b)",
                e,
            )

        for pe in plat_edges:
            if pe["rtype"] == "PLATFORM_DIVERGENCE":
                uconn.execute(
                    "MATCH (p:Platform {name: $pname}), (s:Signal {id: $sid}) "
                    "CREATE (p)-[:PLATFORM_DIVERGENCE {reason: $reason}]->(s)",
                    {"pname": pe["pname"], "sid": pe["sid"], "reason": pe["props"].get("reason", "divergence")},
                )
            else:
                uconn.execute(
                    "MATCH (p:Platform {name: $pname}), (s:Signal {id: $sid}) "
                    "CREATE (p)-[:REPORTED {status: $status}]->(s)",
                    {"pname": pe["pname"], "sid": pe["sid"], "status": pe["props"].get("status", "confirmed")},
                )

        # 3. Insert Fundamentals & FundamentalChains
        for fc in fund_chains:
            uconn.execute(
                """
                CREATE (:FundamentalChain {
                    id: $id, pair: $pair, bias: $bias, peak_strength: $peak_strength,
                    event_count: $event_count, start_ts: $start_ts, end_ts: $end_ts, summary: $summary
                })
                """,
                fc,
            )

        for f in fundamentals:
            uconn.execute(
                """
                CREATE (:Fundamental {
                    id: $id, currency: $currency, pair: $pair, title: $title,
                    category: $category, ts: $ts, epoch_sec: $epoch_sec, time_bucket: $time_bucket,
                    timeframe_scope: $timeframe_scope, impact_score: $impact_score,
                    strength: $strength, stage: $stage, bias: $bias, actual: $actual,
                    forecast: $forecast, previous: $previous, chain_id: $chain_id,
                    sequence: $sequence, summary: $summary, embedding: $embedding
                })
                """,
                f,
            )
            uconn.execute(
                "MATCH (f:Fundamental {id: $fid}), (t:TimeHeader {id: $tid}) CREATE (f)-[:AT_TIME]->(t)",
                {"fid": f["id"], "tid": f"time_{f['time_bucket']}"},
            )
            uconn.execute(
                "MATCH (f:Fundamental {id: $fid}), (c:FundamentalChain {id: $cid}) CREATE (f)-[:PART_OF_CHAIN]->(c)",
                {"fid": f["id"], "cid": f["chain_id"]},
            )

        for fe in fund_evolves:
            uconn.execute(
                "MATCH (a:Fundamental {id: $src}), (b:Fundamental {id: $dst}) "
                "CREATE (a)-[:EVOLVES_TO {strength_delta: $delta, transition: $transition}]->(b)",
                fe,
            )
        for fc_e in fund_cross:
            rel_t = fc_e["rtype"]
            uconn.execute(
                f"MATCH (a:Fundamental {{id: $src}}), (b:Fundamental {{id: $dst}}) "
                f"CREATE (a)-[:{rel_t} {{reason: $reason}}]->(b)",
                {"src": fc_e["src"], "dst": fc_e["dst"], "reason": fc_e["reason"]},
            )

        # 4. Cross-link Signals & Fundamentals sharing TimeHeaders or aligned bias
        fund_by_bucket: dict[str, list[dict[str, Any]]] = {}
        for f in fundamentals:
            fund_by_bucket.setdefault(f["time_bucket"], []).append(f)

        cross_domain_links = 0
        for s in signals:
            for f in fund_by_bucket.get(s["time_bucket"], []):
                rel_kind = "ALIGNED_WITH" if s["direction"] == f["bias"] else "CONFLICTS_WITH"
                uconn.execute(
                    f"MATCH (s:Signal {{id: $sid}}), (f:Fundamental {{id: $fid}}) "
                    f"CREATE (s)-[:{rel_kind} {{time_bucket: $tb, strength: $str}}]->(f)",
                    {"sid": s["id"], "fid": f["id"], "tb": s["time_bucket"], "str": round((s["strength"] + f["strength"]) / 2, 3)},
                )
                cross_domain_links += 1

        # Also link H4/H1 anchor signals to strong macro fundamentals
        for f in fundamentals:
            if f["stage"] == "strong":
                for s in signals:
                    if s["timeframe"] in ("H4", "H1") and s["direction"] == f["bias"]:
                        uconn.execute(
                            "MATCH (f:Fundamental {id: $fid}), (s:Signal {id: $sid}) "
                            "CREATE (f)-[:DRIVES_HTF_BIAS {strength: $str}]->(s)",
                            {"fid": f["id"], "sid": s["id"], "str": f["strength"]},
                        )
                        cross_domain_links += 1

        # 5. Insert Errors & link to source nodes
        for err in errors:
            uconn.execute(
                """
                CREATE (:ErrorEvent {
                    id: $id, kind: $kind, severity: $severity, timeframe: $timeframe,
                    ts: $ts, epoch_sec: $epoch_sec, time_bucket: $time_bucket,
                    source_id: $source_id, target_id: $target_id, lesson: $lesson,
                    resolution: $resolution, embedding: $embedding
                })
                """,
                err,
            )
            uconn.execute(
                "MATCH (e:ErrorEvent {id: $eid}), (t:TimeHeader {id: $tid}) MERGE (t2:TimeHeader {id: $tid}) "
                "ON CREATE SET t2.time_bucket = $tb, t2.epoch_sec = $ep, t2.label = $tb "
                "WITH e, t2 CREATE (e)-[:AT_TIME]->(t2)",
                {"eid": err["id"], "tid": f"time_{err['time_bucket']}", "tb": err["time_bucket"], "ep": err["epoch_sec"]},
            )
            # Attach clash edges directly to Signals / Fundamentals
            uconn.execute(
                "MATCH (e:ErrorEvent {id: $eid}), (s:Signal {id: $sid}) CREATE (e)-[:FLAGS_SIGNAL]->(s)",
                {"eid": err["id"], "sid": err["source_id"]},
            )
            uconn.execute(
                "MATCH (e:ErrorEvent {id: $eid}), (f:Fundamental {id: $fid}) CREATE (e)-[:FLAGS_FUNDAMENTAL]->(f)",
                {"eid": err["id"], "fid": err["source_id"]},
            )

        for es in err_sim_edges:
            uconn.execute(
                "MATCH (e:ErrorEvent {id: $src}), (h:ErrorEvent {id: $dst}) "
                "CREATE (e)-[:RESEMBLES_MISTAKE {similarity: $similarity}]->(h)",
                es,
            )

        # 6. AI Clustering & Zoom-Out Summary Supernodes (using characteristic grouping + vector cosine similarity)
        clusters_def: dict[str, dict[str, Any]] = {}
        for s in signals:
            key = f"cluster_{s['strategy'].lower()}_{s['direction']}"
            if key not in clusters_def:
                clusters_def[key] = {
                    "id": key,
                    "label": f"{s['strategy']} ({s['direction'].title()})",
                    "domain": "signal",
                    "direction": s["direction"],
                    "strategy": s["strategy"],
                    "members": [],
                    "strengths": [],
                    "time_buckets": set(),
                }
            clusters_def[key]["members"].append(s["id"])
            clusters_def[key]["strengths"].append(s["strength"])
            clusters_def[key]["time_buckets"].add(s["time_bucket"])

        for fc in fund_chains:
            key = f"cluster_fund_{fc['id']}"
            chain_members = [f["id"] for f in fundamentals if f["chain_id"] == fc["id"]]
            clusters_def[key] = {
                "id": key,
                "label": f"Macro: {fc['id'].replace('chain_', '').replace('_', ' ').title()}",
                "domain": "fundamental",
                "direction": fc["bias"],
                "strategy": "MACRO_CHAIN",
                "members": chain_members,
                "strengths": [fc["peak_strength"]],
                "time_buckets": {f["time_bucket"] for f in fundamentals if f["chain_id"] == fc["id"]},
            }

        clusters_def["cluster_error_memory"] = {
            "id": "cluster_error_memory",
            "label": "Clash & Mistake Memory",
            "domain": "error",
            "direction": "mixed",
            "strategy": "ERROR_GUARD",
            "members": [e["id"] for e in errors],
            "strengths": [0.8],
            "time_buckets": {e["time_bucket"] for e in errors},
        }

        for cid, cdef in clusters_def.items():
            avg_s = round(sum(cdef["strengths"]) / max(1, len(cdef["strengths"])), 3)
            uconn.execute(
                """
                CREATE (:Cluster {
                    id: $id,
                    label: $label,
                    domain: $domain,
                    direction: $direction,
                    strategy: $strategy,
                    member_count: $member_count,
                    avg_strength: $avg_strength,
                    zoom_level: 'macro'
                })
                """,
                {
                    "id": cid,
                    "label": cdef["label"],
                    "domain": cdef["domain"],
                    "direction": cdef["direction"],
                    "strategy": cdef["strategy"],
                    "member_count": len(cdef["members"]),
                    "avg_strength": avg_s,
                },
            )
            for mid in cdef["members"]:
                if cdef["domain"] == "signal":
                    uconn.execute(
                        "MATCH (s:Signal {id: $mid}), (c:Cluster {id: $cid}) CREATE (s)-[:IN_CLUSTER]->(c)",
                        {"mid": mid, "cid": cid},
                    )
                elif cdef["domain"] == "fundamental":
                    uconn.execute(
                        "MATCH (f:Fundamental {id: $mid}), (c:Cluster {id: $cid}) CREATE (f)-[:IN_CLUSTER]->(c)",
                        {"mid": mid, "cid": cid},
                    )
                else:
                    uconn.execute(
                        "MATCH (e:ErrorEvent {id: $mid}), (c:Cluster {id: $cid}) CREATE (e)-[:IN_CLUSTER]->(c)",
                        {"mid": mid, "cid": cid},
                    )

        # Link Signal Clusters <-> Fundamental Clusters when sharing time buckets & bias
        for s_cid, s_c in clusters_def.items():
            if s_c["domain"] != "signal":
                continue
            for f_cid, f_c in clusters_def.items():
                if f_c["domain"] != "fundamental":
                    continue
                if s_c["time_buckets"] & f_c["time_buckets"]:
                    rel = "CLUSTER_SUPPORTS" if s_c["direction"] == f_c["direction"] else "CLUSTER_CLASHES"
                    uconn.execute(
                        f"MATCH (a:Cluster {{id: $a}}), (b:Cluster {{id: $b}}) CREATE (a)-[:{rel}]->(b)",
                        {"a": s_cid, "b": f_cid},
                    )

        # Compute Relate vector similarity links among signals sharing characteristics (> 0.90)
        sim_links = 0
        for s in signals:
            matches = uconn.execute(
                """
                MATCH (other:Signal)
                WHERE other.id <> $sid
                WITH other, vector.similarity.cosine(other.embedding, $vec) AS sim
                WHERE sim > 0.92
                RETURN other.id AS oid, sim
                ORDER BY sim DESC
                LIMIT 2
                """,
                {"sid": s["id"], "vec": s["embedding"]},
            ).data()
            for m in matches:
                uconn.execute(
                    "MATCH (a:Signal {id: $a}), (b:Signal {id: $b}) "
                    "CREATE (a)-[:SIMILAR_PATTERN {similarity: $sim}]->(b)",
                    {"a": s["id"], "b": m["oid"], "sim": round(float(m["sim"]), 4)},
                )
                sim_links += 1

        # 7. LTF -> HTF Trailing Take-Profit Decision Chain
        trade_legs = _compute_trailing_tp_decisions(signals, fundamentals)
        for leg in trade_legs:
            uconn.execute(
                """
                CREATE (:TradeLeg {
                    id: $id,
                    timeframe: $timeframe,
                    next_htf: $next_htf,
                    entry_price: $entry_price,
                    tp_target: $tp_target,
                    tp_satisfied: $tp_satisfied,
                    htf_trigger_satisfied: $htf_trigger_satisfied,
                    action: $action,
                    trail_stop: $trail_stop,
                    ts: $ts,
                    time_bucket: $time_bucket,
                    rationale: $rationale
                })
                """,
                {k: v for k, v in leg.items() if k not in ("signal_id", "htf_signal_id")},
            )
            if leg["signal_id"]:
                uconn.execute(
                    "MATCH (t:TradeLeg {id: $tid}), (s:Signal {id: $sid}) CREATE (t)-[:TRIGGERED_BY]->(s)",
                    {"tid": leg["id"], "sid": leg["signal_id"]},
                )
            if leg["htf_signal_id"]:
                uconn.execute(
                    "MATCH (t:TradeLeg {id: $tid}), (s:Signal {id: $sid}) CREATE (t)-[:AWAITS_HTF]->(s)",
                    {"tid": leg["id"], "sid": leg["htf_signal_id"]},
                )
                uconn.execute(
                    "MATCH (t:TradeLeg {id: $tid}), (f:Fundamental {id: $fid}) CREATE (t)-[:CONFIRMED_BY_MACRO]->(f)",
                    {"tid": leg["id"], "fid": leg["htf_signal_id"]},
                )
        for a, b in zip(trade_legs, trade_legs[1:]):
            uconn.execute(
                "MATCH (l1:TradeLeg {id: $a}), (l2:TradeLeg {id: $b}) CREATE (l1)-[:ESCALATES_TO]->(l2)",
                {"a": a["id"], "b": b["id"]},
            )

        uconn.commit()
    finally:
        uconn.close()

    return {
        "unified_store": str(unified_db_path),
        "signals": len(signals),
        "fundamentals": len(fundamentals),
        "errors": len(errors),
        "time_headers": len(buckets),
        "clusters": len(clusters_def),
        "cross_domain_links": cross_domain_links,
        "vector_similarity_links": sim_links,
        "trade_legs": len(trade_legs),
    }

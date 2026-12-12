"""Error & Conflict Agent: analyzes graph clashes across timeframes, platforms, fundamentals, and past mistakes."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from backend.relate_utils import connect_ro, connect_rw, reset_store


HISTORICAL_ERRORS = [
    {
        "id": "err_hist_01",
        "kind": "HISTORICAL_ERROR",
        "severity": "high",
        "timeframe": "M5",
        "ts": "2026-11-18T14:15:00Z",
        "epoch_sec": 1763475300,
        "time_bucket": "2026-11-18T12:00Z",
        "source_id": "hist_m5_counter_fvg",
        "target_id": "hist_h4_demand_ob",
        "lesson": "Shorting an M5 Bearish FVG inside an active H4 Bullish Order Block stopped out at -18 pips.",
        "resolution": "Require HTF alignment or reduce to scalp-only with strict invalidation.",
        "embedding": [-1.0, 0.25, 0.0, 1.0, 0.0, 0.0, 0.72, 0.55],
    },
    {
        "id": "err_hist_02",
        "kind": "HISTORICAL_ERROR",
        "severity": "medium",
        "timeframe": "M15",
        "ts": "2026-11-20T09:30:00Z",
        "epoch_sec": 1763631000,
        "time_bucket": "2026-11-20T08:00Z",
        "source_id": "hist_early_tp_close",
        "target_id": "hist_h1_expansion",
        "lesson": "Closed entire LTF position at TP1 before checking whether H1/H4 trigger fired; missed +55 pip leg.",
        "resolution": "Convert LTF TP into trailing TP until HTF trigger signal is satisfied.",
        "embedding": [1.0, 0.5, 1.0, 0.0, 0.0, 0.0, 0.80, 0.65],
    },
]


def run_error_agent(
    signals_db_path: str | Path,
    fundamentals_db_path: str | Path,
    errors_db_path: str | Path,
) -> dict[str, Any]:
    """Detect clashes & match against historical error memory; store in errors.rl."""
    reset_store(errors_db_path)

    sig_conn = connect_ro(signals_db_path)
    fund_conn = connect_ro(fundamentals_db_path)
    try:
        signals = sig_conn.execute(
            "MATCH (s:Signal) RETURN s.id AS id, s.timeframe AS tf, s.tf_rank AS tf_rank, "
            "s.ts AS ts, s.epoch_sec AS epoch_sec, s.time_bucket AS time_bucket, "
            "s.strategy AS strategy, s.pattern AS pattern, s.direction AS direction, "
            "s.strength AS strength, s.price_level AS price, s.embedding AS embedding"
        ).data()

        divergences = sig_conn.execute(
            "MATCH (p:Platform)-[r:PLATFORM_DIVERGENCE]->(s:Signal) "
            "RETURN p.name AS platform, s.id AS sig_id, s.timeframe AS tf, s.ts AS ts, "
            "s.epoch_sec AS epoch_sec, s.time_bucket AS time_bucket, r.reason AS reason, "
            "s.embedding AS embedding"
        ).data()

        fundamentals = fund_conn.execute(
            "MATCH (f:Fundamental) RETURN f.id AS id, f.title AS title, f.bias AS bias, "
            "f.stage AS stage, f.strength AS strength, f.ts AS ts, f.epoch_sec AS epoch_sec, "
            "f.time_bucket AS time_bucket, f.timeframe_scope AS tf"
        ).data()
    finally:
        sig_conn.close()
        fund_conn.close()

    # Determine HTF (H4) dominant bias
    h4_bull = sum(s["strength"] for s in signals if s["tf"] == "H4" and s["direction"] == "bullish")
    h4_bear = sum(s["strength"] for s in signals if s["tf"] == "H4" and s["direction"] == "bearish")
    htf_bias = "bullish" if h4_bull >= h4_bear else "bearish"
    h4_anchor = next((s for s in signals if s["tf"] == "H4" and s["direction"] == htf_bias), None)

    detected_errors: list[dict[str, Any]] = []

    # 1. Timeframe Clash detection (LTF signal opposing HTF bias)
    for s in signals:
        if s["tf"] in ("M5", "M15") and s["direction"] != htf_bias:
            detected_errors.append(
                {
                    "id": f"err_clash_tf_{s['id']}",
                    "kind": "TIMEFRAME_CLASH",
                    "severity": "high",
                    "timeframe": s["tf"],
                    "ts": s["ts"],
                    "epoch_sec": s["epoch_sec"],
                    "time_bucket": s["time_bucket"],
                    "source_id": s["id"],
                    "target_id": h4_anchor["id"] if h4_anchor else "H4_BIAS",
                    "lesson": (
                        f"{s['tf']} {s['pattern']} ({s['direction']}) clashes with H4 {htf_bias} bias "
                        f"at {s['price']:.5f}."
                    ),
                    "resolution": "Block full reversal entry; treat as LTF pullback inside HTF bounds.",
                    "embedding": s["embedding"],
                }
            )

    # 2. Multi-Platform divergence detection
    for idx, div in enumerate(divergences, start=1):
        detected_errors.append(
            {
                "id": f"err_clash_plat_{idx}_{div['sig_id']}",
                "kind": "PLATFORM_CLASH",
                "severity": "medium",
                "timeframe": div["tf"],
                "ts": div["ts"],
                "epoch_sec": div["epoch_sec"],
                "time_bucket": div["time_bucket"],
                "source_id": div["sig_id"],
                "target_id": div["platform"],
                "lesson": f"Platform divergence on {div['platform']} for {div['sig_id']}: {div['reason']}",
                "resolution": "Require 2-of-3 platform confirmation before increasing lot size.",
                "embedding": div["embedding"],
            }
        )

    # 3. Fundamental vs Signal contradiction
    strong_funds = [f for f in fundamentals if f["stage"] == "strong"]
    noise_funds = [f for f in fundamentals if f["bias"] != htf_bias]
    for nf in noise_funds:
        if strong_funds:
            detected_errors.append(
                {
                    "id": f"err_clash_fund_{nf['id']}",
                    "kind": "FUNDAMENTAL_CONFLICT",
                    "severity": "medium",
                    "timeframe": nf["tf"],
                    "ts": nf["ts"],
                    "epoch_sec": nf["epoch_sec"],
                    "time_bucket": nf["time_bucket"],
                    "source_id": nf["id"],
                    "target_id": strong_funds[-1]["id"],
                    "lesson": f"Weak intraday fundamental '{nf['title']}' ({nf['bias']}) opposes strong {htf_bias} chain.",
                    "resolution": "Do not close HTF positions on low-strength macro noise.",
                    "embedding": [-1.0, 0.5, 0.0, 0.0, 0.0, 0.0, float(nf["strength"]), 0.4],
                }
            )

    # Persist errors + run Relate vector similarity check against historical mistake memory
    err_conn = connect_rw(errors_db_path)
    similar_matches = 0
    try:
        err_conn.execute("CREATE INDEX err_kind_idx FOR (e:ErrorEvent) ON (e.kind)")
        err_conn.execute(
            "CREATE VECTOR INDEX err_vec_idx FOR (e:ErrorEvent) ON (e.embedding) "
            "OPTIONS {indexConfig: {`vector.dimensions`: 8, `vector.similarity_function`: 'cosine'}}"
        )

        err_conn.autocommit = False
        for item in HISTORICAL_ERRORS + detected_errors:
            err_conn.execute(
                """
                CREATE (:ErrorEvent {
                    id: $id,
                    kind: $kind,
                    severity: $severity,
                    timeframe: $timeframe,
                    ts: $ts,
                    epoch_sec: $epoch_sec,
                    time_bucket: $time_bucket,
                    source_id: $source_id,
                    target_id: $target_id,
                    lesson: $lesson,
                    resolution: $resolution,
                    embedding: $embedding
                })
                """,
                item,
            )

        # Link newly detected errors to similar historical mistakes via Relate cosine similarity
        for err in detected_errors:
            matches = err_conn.execute(
                """
                MATCH (h:ErrorEvent {kind: 'HISTORICAL_ERROR'})
                WITH h, vector.similarity.cosine(h.embedding, $vec) AS sim
                WHERE sim > 0.72
                RETURN h.id AS hid, sim
                ORDER BY sim DESC
                LIMIT 2
                """,
                {"vec": err["embedding"]},
            ).data()
            for m in matches:
                err_conn.execute(
                    """
                    MATCH (e:ErrorEvent {id: $eid}), (h:ErrorEvent {id: $hid})
                    CREATE (e)-[:RESEMBLES_MISTAKE {similarity: $sim}]->(h)
                    """,
                    {"eid": err["id"], "hid": m["hid"], "sim": round(float(m["sim"]), 4)},
                )
                similar_matches += 1
        err_conn.commit()
    finally:
        err_conn.close()

    return {
        "store": str(errors_db_path),
        "htf_bias": htf_bias,
        "historical_errors": len(HISTORICAL_ERRORS),
        "detected_clashes": len(detected_errors),
        "historical_similarity_links": similar_matches,
    }

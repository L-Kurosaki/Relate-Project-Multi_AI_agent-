"""Fundamental Agent: builds interconnected macro nodes showing weak -> building -> strong evolution."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path
from typing import Any

from backend.market_data import FundamentalRelease, TIMEFRAME_RANK
from backend.relate_utils import connect_rw, reset_store


def _fund_embedding(f: FundamentalRelease) -> list[float]:
    d = 1.0 if f.bias == "bullish" else (-1.0 if f.bias == "bearish" else 0.0)
    tf_rank = TIMEFRAME_RANK.get(f.timeframe_scope, 2) / 4.0
    return [
        round(d, 4),
        round(tf_rank, 4),
        0.0,
        0.0,
        0.0,
        0.0,
        round(f.strength, 4),
        round(f.impact_score, 4),
    ]


def run_fundamental_agent(
    releases: list[FundamentalRelease],
    db_path: str | Path,
) -> dict[str, Any]:
    """Write interconnected Fundamental nodes and evolution chains into fundamentals.rl."""
    reset_store(db_path)
    conn = connect_rw(db_path)
    chain_links = 0
    cross_links = 0

    try:
        conn.execute("CREATE INDEX fund_bucket_idx FOR (f:Fundamental) ON (f.time_bucket)")
        conn.execute("CREATE INDEX fund_chain_idx FOR (f:Fundamental) ON (f.chain_id)")
        conn.execute(
            "CREATE VECTOR INDEX fund_vec_idx FOR (f:Fundamental) ON (f.embedding) "
            "OPTIONS {indexConfig: {`vector.dimensions`: 8, `vector.similarity_function`: 'cosine'}}"
        )

        conn.autocommit = False
        chains: dict[str, list[FundamentalRelease]] = {}
        for rel in releases:
            chains.setdefault(rel.chain_id, []).append(rel)
            payload = asdict(rel)
            payload["embedding"] = _fund_embedding(rel)
            conn.execute(
                """
                CREATE (:Fundamental {
                    id: $id,
                    currency: $currency,
                    pair: $pair,
                    title: $title,
                    category: $category,
                    ts: $ts,
                    epoch_sec: $epoch_sec,
                    time_bucket: $time_bucket,
                    timeframe_scope: $timeframe_scope,
                    impact_score: $impact_score,
                    strength: $strength,
                    stage: $stage,
                    bias: $bias,
                    actual: $actual,
                    forecast: $forecast,
                    previous: $previous,
                    chain_id: $chain_id,
                    sequence: $sequence,
                    summary: $summary,
                    embedding: $embedding
                })
                """,
                payload,
            )

        # Build chain summary nodes (for zoom-out shrinking) & progression links
        for chain_id, items in chains.items():
            items_sorted = sorted(items, key=lambda x: x.sequence)
            peak_strength = max(x.strength for x in items_sorted)
            dominant_bias = items_sorted[-1].bias
            conn.execute(
                """
                CREATE (:FundamentalChain {
                    id: $cid,
                    pair: 'EUR/USD',
                    bias: $bias,
                    peak_strength: $peak_strength,
                    event_count: $cnt,
                    start_ts: $start_ts,
                    end_ts: $end_ts,
                    summary: $summary
                })
                """,
                {
                    "cid": chain_id,
                    "bias": dominant_bias,
                    "peak_strength": peak_strength,
                    "cnt": len(items_sorted),
                    "start_ts": items_sorted[0].ts,
                    "end_ts": items_sorted[-1].ts,
                    "summary": f"{chain_id}: {items_sorted[0].stage} -> {items_sorted[-1].stage} ({dominant_bias})",
                },
            )
            for item in items_sorted:
                conn.execute(
                    """
                    MATCH (f:Fundamental {id: $fid}), (c:FundamentalChain {id: $cid})
                    CREATE (f)-[:PART_OF_CHAIN]->(c)
                    """,
                    {"fid": item.id, "cid": chain_id},
                )
            for prev_f, next_f in zip(items_sorted, items_sorted[1:]):
                delta = round(next_f.strength - prev_f.strength, 3)
                conn.execute(
                    """
                    MATCH (a:Fundamental {id: $a}), (b:Fundamental {id: $b})
                    CREATE (a)-[:EVOLVES_TO {strength_delta: $delta, transition: $trans}]->(b)
                    """,
                    {
                        "a": prev_f.id,
                        "b": next_f.id,
                        "delta": delta,
                        "trans": f"{prev_f.stage}->{next_f.stage}",
                    },
                )
                chain_links += 1

        # Cross-chain reinforcement / contradiction links
        conn.execute(
            """
            MATCH (a:Fundamental {id: 'fund_usd_02'}), (b:Fundamental {id: 'fund_eur_02'})
            CREATE (a)-[:REINFORCES {reason: 'USD cooling + EUR PMI beat widen EUR/USD bullish spread'}]->(b)
            """
        )
        conn.execute(
            """
            MATCH (a:Fundamental {id: 'fund_usd_03'}), (b:Fundamental {id: 'fund_eur_03'})
            CREATE (a)-[:REINFORCES {reason: 'Cool US Core PCE + Hawkish ECB align on H4 1.0940 target'}]->(b)
            """
        )
        conn.execute(
            """
            MATCH (a:Fundamental {id: 'fund_noise_01'}), (b:Fundamental {id: 'fund_usd_03'})
            CREATE (a)-[:CONTRADICTS {reason: 'Short-term inventory noise opposes core disinflation chain'}]->(b)
            """
        )
        cross_links = 3
        conn.commit()
    finally:
        conn.close()

    return {
        "store": str(db_path),
        "fundamentals_written": len(releases),
        "chains": len(chains),
        "evolution_links": chain_links,
        "cross_links": cross_links,
    }

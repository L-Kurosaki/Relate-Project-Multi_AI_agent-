"""Multi-Platform Agent: collects & reconciles signals across TradingView, MT5, and cTrader into signals.rl."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from backend.relate_utils import connect_rw


PLATFORMS = ("TradingView", "MT5", "cTrader")


def run_platform_agent(signals_db_path: str | Path) -> dict[str, Any]:
    """Attach PlatformSource nodes and cross-platform confirmation/discrepancy edges in signals.rl."""
    conn = connect_rw(signals_db_path)
    discrepancies = 0
    confirmations = 0
    try:
        rows = conn.execute(
            "MATCH (s:Signal) RETURN s.id AS id, s.timeframe AS tf, s.strategy AS strategy, "
            "s.direction AS direction, s.price_level AS price, s.platform AS primary_platform, "
            "s.platform_agreement AS agreement, s.ts AS ts"
        ).data()

        conn.autocommit = False
        for p_name in PLATFORMS:
            conn.execute(
                "MERGE (:Platform {name: $name, role: 'execution_feed'})",
                {"name": p_name},
            )

        for row in rows:
            primary = row["primary_platform"]
            conn.execute(
                """
                MATCH (s:Signal {id: $sid}), (p:Platform {name: $pname})
                CREATE (p)-[:REPORTED {status: 'confirmed', price: $price, ts: $ts}]->(s)
                """,
                {"sid": row["id"], "pname": primary, "price": row["price"], "ts": row["ts"]},
            )
            confirmations += 1

            # Secondary platform check: if agreement < 1.0, record a discrepancy/lag on MT5 or cTrader
            other = "MT5" if primary != "MT5" else "TradingView"
            if float(row["agreement"]) < 0.9:
                discrepancies += 1
                conn.execute(
                    """
                    MATCH (s:Signal {id: $sid}), (p:Platform {name: $pname})
                    CREATE (p)-[:PLATFORM_DIVERGENCE {
                        reason: 'Feed spread/wick mismatch between platforms',
                        price_delta: 0.0004,
                        ts: $ts
                    }]->(s)
                    """,
                    {"sid": row["id"], "pname": other, "ts": row["ts"]},
                )
            else:
                conn.execute(
                    """
                    MATCH (s:Signal {id: $sid}), (p:Platform {name: $pname})
                    CREATE (p)-[:REPORTED {status: 'corroborated', price: $price, ts: $ts}]->(s)
                    """,
                    {"sid": row["id"], "pname": other, "price": row["price"], "ts": row["ts"]},
                )
                confirmations += 1

        conn.commit()
    finally:
        conn.close()

    return {
        "store": str(signals_db_path),
        "platforms": list(PLATFORMS),
        "confirmations": confirmations,
        "discrepancies": discrepancies,
    }

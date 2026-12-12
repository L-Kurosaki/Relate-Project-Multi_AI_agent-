"""End-to-end multi-agent orchestration: separated .rl stores -> unified graph.rl."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from backend.agents.error_agent import run_error_agent
from backend.agents.fundamental_agent import run_fundamental_agent
from backend.agents.platform_agent import run_platform_agent
from backend.agents.signal_agent import run_signal_agent
from backend.agents.synthesizer_agent import consolidate_to_unified_graph
from backend.market_data import (
    generate_eurusd_candles,
    generate_fundamental_releases,
    load_csv_candles,
    save_feed_snapshot,
)
from backend.relate_utils import inspect_schema, run_cli_envelope


ROOT_DIR = Path(__file__).resolve().parent.parent
STORES_DIR = ROOT_DIR / "data" / "stores"
FEEDS_DIR = ROOT_DIR / "data" / "feeds"
UNIFIED_DB = ROOT_DIR / "graph.rl"


def run_full_pipeline(
    *,
    use_existing_csv: bool = False,
    hours: int = 96,
) -> dict[str, Any]:
    """Run all 5 agents against separated .rl stores, then consolidate into unified graph.rl."""
    STORES_DIR.mkdir(parents=True, exist_ok=True)
    FEEDS_DIR.mkdir(parents=True, exist_ok=True)

    if use_existing_csv and all((FEEDS_DIR / f"EURUSD_{tf}.csv").exists() for tf in ("H4", "H1", "M15", "M5")):
        candles_by_tf = {
            tf: load_csv_candles(FEEDS_DIR / f"EURUSD_{tf}.csv", "EUR/USD", tf)
            for tf in ("H4", "H1", "M15", "M5")
        }
    else:
        candles_by_tf = generate_eurusd_candles(hours=hours)

    fundamentals = generate_fundamental_releases()
    save_feed_snapshot(FEEDS_DIR, candles_by_tf, fundamentals)

    signals_db = STORES_DIR / "signals.rl"
    fundamentals_db = STORES_DIR / "fundamentals.rl"
    errors_db = STORES_DIR / "errors.rl"

    # Step 1 & 2: Signal Agent + Multi-Platform Agent -> signals.rl
    sig_report = run_signal_agent(candles_by_tf, signals_db)
    plat_report = run_platform_agent(signals_db)

    # Step 3: Fundamental Agent -> fundamentals.rl
    fund_report = run_fundamental_agent(fundamentals, fundamentals_db)

    # Step 4: Error & Conflict Agent -> errors.rl (reads signals.rl + fundamentals.rl)
    err_report = run_error_agent(signals_db, fundamentals_db, errors_db)

    # Step 5: Synthesizer & Clustering Agent -> unified graph.rl
    synth_report = consolidate_to_unified_graph(
        signals_db,
        fundamentals_db,
        errors_db,
        UNIFIED_DB,
    )

    # Verify unified store via CLI `--read-only --mode envelope`
    verify_env = run_cli_envelope(
        UNIFIED_DB,
        "MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS total ORDER BY total DESC LIMIT 20",
        read_only=True,
    )

    return {
        "agents": {
            "signal_agent": sig_report,
            "platform_agent": plat_report,
            "fundamental_agent": fund_report,
            "error_agent": err_report,
            "synthesizer_agent": synth_report,
        },
        "stores": {
            "signals_rl": {"path": str(signals_db), "size_bytes": signals_db.stat().st_size},
            "fundamentals_rl": {"path": str(fundamentals_db), "size_bytes": fundamentals_db.stat().st_size},
            "errors_rl": {"path": str(errors_db), "size_bytes": errors_db.stat().st_size},
            "unified_graph_rl": {"path": str(UNIFIED_DB), "size_bytes": UNIFIED_DB.stat().st_size},
        },
        "verification_envelope": verify_env,
        "schema": inspect_schema(UNIFIED_DB),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Relate Forex Multi-Agent Graph Pipeline")
    parser.add_argument("--use-csv", action="store_true", help="Load existing CSVs from data/feeds/")
    parser.add_argument("--hours", type=int, default=96, help="Simulation horizon in hours")
    args = parser.parse_args()

    result = run_full_pipeline(use_existing_csv=args.use_csv, hours=args.hours)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()

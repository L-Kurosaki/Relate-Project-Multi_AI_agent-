# Relate Forex Multi-Agent Graph Intelligence

Multi-agent Forex analysis and trade-management system powered by **Relate** (`.rl` embedded Cypher + vector search) and **`cosmos.gl`** (`@cosmograph/cosmos`) WebGL GPU graph visualization.

## Architecture

1. **Separated Agent Stores (`data/stores/*.rl`)**
   - `signals.rl` — Written by **Signal Agent** (SMC: `BOS`, `CHoCH`, `OrderBlock`, `LiquiditySweep`; `FVG`; `TrendlineBreak`; `RisingStar` candlestick) + **Multi-Platform Agent** (`TradingView`, `MT5`, `cTrader`).
   - `fundamentals.rl` — Written by **Fundamental Agent** (interconnected macro releases evolving from `weak` → `building` → `strong` via `:EVOLVES_TO`, `:REINFORCES`, `:CONTRADICTS`).
   - `errors.rl` — Written by **Error & Conflict Agent** (detects `TIMEFRAME_CLASH`, `PLATFORM_CLASH`, `FUNDAMENTAL_CONFLICT`, and matches setups against `HISTORICAL_ERROR` memory using `vector.similarity.cosine`).
2. **Unified Consolidated Store (`./graph.rl`)**
   - Compiled transactionally by the **Synthesizer & Clustering Agent** after all agents contribute:
     - Chains `TimeHeader` nodes chronologically (`:NEXT_TIME`) and links Signals, Fundamentals, and Errors via `:AT_TIME`.
     - Builds AI pattern & macro `Cluster` supernodes for **zoom-out GPU Level-of-Detail (LOD)** in `cosmos.gl`.
     - Executes **Top-Down Analysis (`H4 → H1 → M15 → M5`)** and **Bottom-Up Trailing Take-Profit (`M5 → M15 → H1 → H4`)**: when an LTF TP is hit and the HTF trigger is not yet satisfied, it converts to `TRAIL_TP` instead of closing early.

## Quick Start

```bash
cd ~/projects/relate-forex

# 1. Run the 5-agent pipeline (separated .rl -> unified graph.rl)
python3 -m backend.pipeline

# 2. Start the backend + built frontend UI (http://127.0.0.1:8787)
python3 backend/server.py
```

For Vite hot-reload during development:
```bash
cd ~/projects/relate-forex/frontend && npm run dev
```

## Example Read-Only Relate CLI Queries

```bash
relate query --database ./graph.rl --read-only --mode envelope \
  "MATCH (t:TradeLeg) RETURN t.timeframe, t.next_htf, t.action, t.tp_target, t.trail_stop ORDER BY t.ts LIMIT 10"
```

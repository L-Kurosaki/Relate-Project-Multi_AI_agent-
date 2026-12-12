"""Export a static JSON snapshot of the Relate Forex stores for GitHub Pages."""

from __future__ import annotations

import json
from pathlib import Path
import sys
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from backend.pipeline import STORES_DIR, UNIFIED_DB, run_full_pipeline
from backend.relate_utils import inspect_schema, run_cli_envelope
from backend.server import (
    _query_errors,
    _query_fundamentals,
    _query_graph_payload,
    _query_trailing_tp,
    _store_for_layer,
)

TIMEFRAMES = ("ALL", "H4", "H1", "M15", "M5")
LAYERS = ("unified", "signals", "fundamentals", "errors")
PRESET_CYPHERS = [
    "MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS total ORDER BY total DESC LIMIT 20",
    "MATCH (t:TradeLeg) RETURN t.timeframe AS tf, t.next_htf AS next_htf, t.tp_target AS tp, t.action AS action, t.trail_stop AS trail_stop ORDER BY t.ts ASC LIMIT 10",
    "MATCH (a:Fundamental)-[r:EVOLVES_TO]->(b:Fundamental) RETURN a.title AS from_event, a.stage AS from_stage, b.title AS to_event, b.stage AS to_stage, r.strength_delta AS delta LIMIT 20",
    "MATCH (a:Signal)-[r:SIMILAR_PATTERN]->(b:Signal) RETURN a.timeframe AS tf_a, a.pattern AS pat_a, b.timeframe AS tf_b, b.pattern AS pat_b, r.similarity AS sim ORDER BY sim DESC LIMIT 15",
    "MATCH (e:ErrorEvent)-[r:RESEMBLES_MISTAKE]->(h:ErrorEvent) RETURN e.kind AS kind, e.timeframe AS tf, e.lesson AS clash, h.lesson AS historical_lesson, r.similarity AS sim LIMIT 15",
]


def _relative_store_path(raw_path: str) -> str:
    try:
        return str(Path(raw_path).resolve().relative_to(ROOT_DIR.resolve()))
    except ValueError:
        return Path(raw_path).name


def export_static_demo(output_path: Path | None = None) -> Path:
    """Export all graph views, side panels, and preset Cypher results to JSON."""
    if not UNIFIED_DB.exists():
        run_full_pipeline()

    out = output_path or (ROOT_DIR / "frontend" / "public" / "demo-data.json")
    out.parent.mkdir(parents=True, exist_ok=True)

    graphs: dict[str, Any] = {}
    for layer in LAYERS:
        lods = ("macro", "detail") if layer == "unified" else ("detail",)
        for lod in lods:
            tfs = ("ALL",) if lod == "macro" else TIMEFRAMES
            for tf in tfs:
                payload = _query_graph_payload(layer=layer, lod=lod, timeframe=tf, limit=400)
                if "meta" in payload and "database" in payload["meta"]:
                    payload["meta"]["database"] = _relative_store_path(payload["meta"]["database"])
                graphs[f"{layer}:{lod}:{tf}"] = payload

    stores: dict[str, Any] = {}
    for name, path in [
        ("signals", STORES_DIR / "signals.rl"),
        ("fundamentals", STORES_DIR / "fundamentals.rl"),
        ("errors", STORES_DIR / "errors.rl"),
        ("unified", UNIFIED_DB),
    ]:
        info = inspect_schema(path)
        if "path" in info:
            info["path"] = _relative_store_path(info["path"])
        stores[name] = info

    presets: dict[str, Any] = {}
    for layer in LAYERS:
        db_path = _store_for_layer(layer)
        if not db_path.exists():
            continue
        for cypher in PRESET_CYPHERS:
            key = f"{layer}:{cypher}"
            try:
                presets[key] = run_cli_envelope(
                    db_path,
                    cypher,
                    read_only=True,
                    max_rows=50,
                    logical_graph_size_limit="256MB",
                )
            except Exception as exc:
                presets[key] = {"error": str(exc)}

    snapshot = {
        "graphs": graphs,
        "stats": {"stores": stores},
        "trailingTp": _query_trailing_tp(),
        "fundamentals": _query_fundamentals(),
        "errors": _query_errors(),
        "presets": presets,
    }
    out.write_text(json.dumps(snapshot, separators=(",", ":")), encoding="utf-8")
    return out


if __name__ == "__main__":
    dest = export_static_demo()
    print(f"Exported static demo snapshot to {dest} ({dest.stat().st_size / 1024:.1f} KB)")

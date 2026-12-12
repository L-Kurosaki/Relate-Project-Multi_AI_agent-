"""HTTP API server exposing separated .rl stores and unified graph.rl for cosmos.gl & CLI queries."""

from __future__ import annotations

import csv
import json
import mimetypes
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

# Ensure project root is importable when run as `python3 backend/server.py`
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from backend.pipeline import FEEDS_DIR, STORES_DIR, UNIFIED_DB, run_full_pipeline
from backend.relate_utils import inspect_schema, run_cli_envelope

FRONTEND_DIST = ROOT_DIR / "frontend" / "dist"


NODE_COLORS = {
    "TimeHeader": "#38bdf8",       # sky cyan
    "Signal_bullish": "#22c55e",   # emerald green
    "Signal_bearish": "#f43f5e",   # rose red
    "Fundamental": "#f59e0b",      # amber gold
    "FundamentalChain": "#fbbf24",
    "ErrorEvent": "#ef4444",       # bright red
    "Cluster": "#a855f7",          # violet
    "Platform": "#64748b",         # slate
    "TradeLeg": "#14b8a6",         # teal
}


def _store_for_layer(layer: str) -> Path:
    mapping = {
        "unified": UNIFIED_DB,
        "signals": STORES_DIR / "signals.rl",
        "fundamentals": STORES_DIR / "fundamentals.rl",
        "errors": STORES_DIR / "errors.rl",
    }
    return mapping.get(layer, UNIFIED_DB)


def _envelope_rows_as_dicts(env: dict[str, Any]) -> list[dict[str, Any]]:
    cols = env.get("columns", [])
    rows = env.get("rows", [])
    out: list[dict[str, Any]] = []
    for row in rows:
        if isinstance(row, dict):
            out.append(row)
        else:
            out.append(dict(zip(cols, row)))
    return out


def _query_graph_payload(
    layer: str = "unified",
    lod: str = "detail",
    from_epoch: int | None = None,
    to_epoch: int | None = None,
    timeframe: str | None = None,
    limit: int = 250,
) -> dict[str, Any]:
    db_path = _store_for_layer(layer)
    if not db_path.exists():
        return {"nodes": [], "links": [], "meta": {"exists": False, "db": str(db_path)}}

    limit = max(10, min(int(limit), 1000))
    params: dict[str, Any] = {"limit": limit}

    if layer == "unified" and lod == "macro":
        # GPU-friendly zoomed-out Level of Detail: Cluster supernodes + TimeHeaders + TradeLegs + FundamentalChains
        nodes_cypher = """
        MATCH (n)
        WHERE (n:Cluster OR n:TimeHeader OR n:TradeLeg OR n:FundamentalChain)
        RETURN n.id AS id,
               labels(n)[0] AS kind,
               coalesce(n.label, n.title, n.id) AS label,
               coalesce(n.domain, n.timeframe, n.bias, 'timeline') AS group,
               coalesce(n.direction, n.bias, n.action, 'neutral') AS direction,
               coalesce(n.avg_strength, n.peak_strength, 0.7) AS strength,
               coalesce(n.member_count, n.event_count, 1) AS weight,
               coalesce(n.epoch_sec, 0) AS epoch_sec,
               coalesce(n.time_bucket, n.start_ts, '') AS time_bucket,
               coalesce(n.summary, n.rationale, n.label, '') AS details
        LIMIT $limit
        """
        links_cypher = """
        MATCH (a)-[r]->(b)
        WHERE (a:Cluster OR a:TimeHeader OR a:TradeLeg OR a:FundamentalChain)
          AND (b:Cluster OR b:TimeHeader OR b:TradeLeg OR b:FundamentalChain)
        RETURN a.id AS source, b.id AS target, type(r) AS relType
        LIMIT $limit
        """
    else:
        filters: list[str] = []
        if from_epoch is not None:
            filters.append("(n.epoch_sec IS NULL OR n.epoch_sec >= $from_epoch)")
            params["from_epoch"] = int(from_epoch)
        if to_epoch is not None:
            filters.append("(n.epoch_sec IS NULL OR n.epoch_sec <= $to_epoch)")
            params["to_epoch"] = int(to_epoch)
        if timeframe and timeframe != "ALL":
            filters.append("(n.timeframe IS NULL OR n.timeframe = $tf OR n.timeframe_scope = $tf)")
            params["tf"] = timeframe
        where_clause = f"WHERE {' AND '.join(filters)}" if filters else ""

        nodes_cypher = f"""
        MATCH (n)
        {where_clause}
        RETURN coalesce(n.id, n.name) AS id,
               labels(n)[0] AS kind,
               coalesce(n.pattern, n.title, n.label, n.kind, n.name, n.timeframe, n.id) AS label,
               coalesce(n.timeframe, n.timeframe_scope, n.domain, n.severity, 'core') AS group,
               coalesce(n.direction, n.bias, n.action, n.stage, 'neutral') AS direction,
               coalesce(n.strength, n.avg_strength, n.peak_strength, 0.55) AS strength,
               coalesce(n.member_count, 1) AS weight,
               coalesce(n.epoch_sec, 0) AS epoch_sec,
               coalesce(n.time_bucket, n.ts, '') AS time_bucket,
               coalesce(n.summary, n.lesson, n.rationale, n.role, '') AS details,
               coalesce(n.strategy, n.category, n.kind, '') AS strategy,
               coalesce(n.stage, '') AS stage,
               coalesce(n.platform, '') AS platform,
               coalesce(n.price_level, n.tp_target, 0.0) AS price_level
        LIMIT $limit
        """
        links_cypher = """
        MATCH (a)-[r]->(b)
        RETURN coalesce(a.id, a.name) AS source,
               coalesce(b.id, b.name) AS target,
               type(r) AS relType
        LIMIT $edge_limit
        """

    nodes_env = run_cli_envelope(
        db_path,
        nodes_cypher,
        params=params,
        read_only=True,
        max_rows=limit,
        logical_graph_size_limit="256MB",
    )
    node_dicts = _envelope_rows_as_dicts(nodes_env)
    node_ids = {n["id"] for n in node_dicts if n.get("id")}

    edge_params = {"limit": limit, "edge_limit": limit * 3}
    links_env = run_cli_envelope(
        db_path,
        links_cypher,
        params=edge_params if "edge_limit" in links_cypher else {"limit": limit},
        read_only=True,
        max_rows=limit * 3,
        logical_graph_size_limit="256MB",
    )
    raw_links = _envelope_rows_as_dicts(links_env)
    links = [
        lnk
        for lnk in raw_links
        if lnk.get("source") in node_ids and lnk.get("target") in node_ids
    ]

    for n in node_dicts:
        kind = n.get("kind", "Node")
        if kind == "Signal":
            key = f"Signal_{n.get('direction', 'bullish')}"
            n["color"] = NODE_COLORS.get(key, "#22c55e")
        else:
            n["color"] = NODE_COLORS.get(kind, "#94a3b8")
        base_size = 7.0 + float(n.get("strength") or 0.5) * 9.0
        if kind == "Cluster":
            base_size = 14.0 + min(18.0, float(n.get("weight") or 1) * 1.4)
        elif kind == "TimeHeader":
            base_size = 10.0
        elif kind == "TradeLeg":
            base_size = 13.0
        n["size"] = round(base_size, 2)

    return {
        "nodes": node_dicts,
        "links": links,
        "meta": {
            "exists": True,
            "layer": layer,
            "lod": lod,
            "database": str(db_path),
            "node_count": len(node_dicts),
            "link_count": len(links),
            "truncated": bool(nodes_env.get("truncated", False)),
            "timings_ms": nodes_env.get("timings", {}),
        },
    }


def _query_trailing_tp() -> dict[str, Any]:
    if not UNIFIED_DB.exists():
        return {"legs": []}
    env = run_cli_envelope(
        UNIFIED_DB,
        """
        MATCH (t:TradeLeg)
        OPTIONAL MATCH (t)-[:TRIGGERED_BY]->(s:Signal)
        OPTIONAL MATCH (t)-[:AWAITS_HTF]->(htf:Signal)
        RETURN t.id AS id, t.timeframe AS timeframe, t.next_htf AS next_htf,
               t.entry_price AS entry_price, t.tp_target AS tp_target,
               t.tp_satisfied AS tp_satisfied, t.htf_trigger_satisfied AS htf_trigger_satisfied,
               t.action AS action, t.trail_stop AS trail_stop, t.ts AS ts,
               t.rationale AS rationale,
               s.pattern AS trigger_pattern, htf.pattern AS htf_pattern
        ORDER BY t.ts ASC
        LIMIT 20
        """,
        read_only=True,
    )
    return {"legs": _envelope_rows_as_dicts(env), "timings": env.get("timings", {})}


def _query_errors() -> dict[str, Any]:
    err_db = STORES_DIR / "errors.rl"
    target = UNIFIED_DB if UNIFIED_DB.exists() else err_db
    if not target.exists():
        return {"errors": []}
    env = run_cli_envelope(
        target,
        """
        MATCH (e:ErrorEvent)
        OPTIONAL MATCH (e)-[r:RESEMBLES_MISTAKE]->(h:ErrorEvent)
        RETURN e.id AS id, e.kind AS kind, e.severity AS severity,
               e.timeframe AS timeframe, e.ts AS ts, e.source_id AS source_id,
               e.target_id AS target_id, e.lesson AS lesson, e.resolution AS resolution,
               h.id AS similar_to, r.similarity AS similarity
        ORDER BY e.ts DESC
        LIMIT 50
        """,
        read_only=True,
    )
    return {"errors": _envelope_rows_as_dicts(env), "timings": env.get("timings", {})}


def _query_fundamentals() -> dict[str, Any]:
    target = UNIFIED_DB if UNIFIED_DB.exists() else (STORES_DIR / "fundamentals.rl")
    if not target.exists():
        return {"fundamentals": []}
    env = run_cli_envelope(
        target,
        """
        MATCH (f:Fundamental)
        OPTIONAL MATCH (f)-[ev:EVOLVES_TO]->(nxt:Fundamental)
        RETURN f.id AS id, f.currency AS currency, f.title AS title,
               f.ts AS ts, f.timeframe_scope AS timeframe_scope,
               f.stage AS stage, f.strength AS strength, f.impact_score AS impact_score,
               f.bias AS bias, f.actual AS actual, f.forecast AS forecast,
               f.chain_id AS chain_id, f.sequence AS sequence, f.summary AS summary,
               nxt.id AS evolves_to, ev.strength_delta AS strength_delta
        ORDER BY f.epoch_sec ASC
        LIMIT 50
        """,
        read_only=True,
    )
    return {"fundamentals": _envelope_rows_as_dicts(env), "timings": env.get("timings", {})}


def _load_candles(tf: str = "H1") -> list[dict[str, Any]]:
    csv_path = FEEDS_DIR / f"EURUSD_{tf}.csv"
    if not csv_path.exists():
        return []
    with open(csv_path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    return rows[-120:]


class RelateForexHandler(BaseHTTPRequestHandler):
    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self) -> None:
        self._send_json(HTTPStatus.NO_CONTENT, {})

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)
        try:
            if parsed.path == "/api/health":
                self._send_json(HTTPStatus.OK, {"ok": True, "unified_exists": UNIFIED_DB.exists()})
                return
            if parsed.path == "/api/stats":
                stores = {}
                for name, p in [
                    ("signals", STORES_DIR / "signals.rl"),
                    ("fundamentals", STORES_DIR / "fundamentals.rl"),
                    ("errors", STORES_DIR / "errors.rl"),
                    ("unified", UNIFIED_DB),
                ]:
                    stores[name] = inspect_schema(p)
                self._send_json(HTTPStatus.OK, {"stores": stores})
                return
            if parsed.path == "/api/graph":
                layer = qs.get("layer", ["unified"])[0]
                lod = qs.get("lod", ["detail"])[0]
                tf = qs.get("timeframe", ["ALL"])[0]
                limit = int(qs.get("limit", ["250"])[0])
                from_ep = int(qs["from_epoch"][0]) if "from_epoch" in qs and qs["from_epoch"][0] else None
                to_ep = int(qs["to_epoch"][0]) if "to_epoch" in qs and qs["to_epoch"][0] else None
                self._send_json(
                    HTTPStatus.OK,
                    _query_graph_payload(layer=layer, lod=lod, from_epoch=from_ep, to_epoch=to_ep, timeframe=tf, limit=limit),
                )
                return
            if parsed.path == "/api/trailing-tp":
                self._send_json(HTTPStatus.OK, _query_trailing_tp())
                return
            if parsed.path == "/api/errors":
                self._send_json(HTTPStatus.OK, _query_errors())
                return
            if parsed.path == "/api/fundamentals":
                self._send_json(HTTPStatus.OK, _query_fundamentals())
                return
            if parsed.path == "/api/candles":
                tf = qs.get("tf", ["H1"])[0]
                self._send_json(HTTPStatus.OK, {"timeframe": tf, "candles": _load_candles(tf)})
                return
            if not parsed.path.startswith("/api/") and FRONTEND_DIST.exists():
                rel_path = "index.html" if parsed.path in ("", "/") else parsed.path.lstrip("/")
                file_path = (FRONTEND_DIST / rel_path).resolve()
                if str(file_path).startswith(str(FRONTEND_DIST.resolve())) and file_path.is_file():
                    mime, _ = mimetypes.guess_type(str(file_path))
                    data = file_path.read_bytes()
                    self.send_response(HTTPStatus.OK)
                    self.send_header("Content-Type", mime or "application/octet-stream")
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                    return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {parsed.path}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            body = json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Invalid JSON body"})
            return

        try:
            if parsed.path == "/api/pipeline/run":
                use_csv = bool(body.get("use_csv", False))
                hours = int(body.get("hours", 96))
                res = run_full_pipeline(use_existing_csv=use_csv, hours=hours)
                self._send_json(HTTPStatus.OK, res)
                return
            if parsed.path == "/api/query":
                layer = str(body.get("layer", "unified"))
                cypher = str(body.get("cypher", "")).strip()
                params = body.get("params") or None
                max_rows = int(body.get("max_rows", 100))
                if not cypher:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "Missing 'cypher' query"})
                    return
                db_path = _store_for_layer(layer)
                if not db_path.exists():
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Store does not exist: {db_path}"})
                    return
                env = run_cli_envelope(
                    db_path,
                    cypher,
                    params=params,
                    read_only=True,
                    max_rows=max_rows,
                    logical_graph_size_limit="256MB",
                )
                self._send_json(HTTPStatus.OK, env)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {parsed.path}"})
        except Exception as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    def log_message(self, format: str, *args: Any) -> None:
        # Keep console logs clean
        return


def main() -> None:
    if not UNIFIED_DB.exists():
        run_full_pipeline()
    server = ThreadingHTTPServer(("127.0.0.1", 8787), RelateForexHandler)
    print("Relate Forex API listening on http://127.0.0.1:8787")
    server.serve_forever()


if __name__ == "__main__":
    main()

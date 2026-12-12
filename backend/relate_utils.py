"""Utilities for interacting safely with Relate (.rl) databases via Python & CLI."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import relate


def ensure_parent(path: str | Path) -> Path:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def connect_rw(db_path: str | Path) -> relate.Connection:
    """Open a writable Relate connection (single writer per store)."""
    p = ensure_parent(db_path)
    return relate.connect(str(p))


def connect_ro(db_path: str | Path) -> relate.Connection:
    """Open a read-only Relate connection."""
    return relate.connect(str(db_path), read_only=True)


def run_cli_envelope(
    db_path: str | Path,
    cypher: str,
    params: dict[str, Any] | None = None,
    *,
    read_only: bool = True,
    max_rows: int = 500,
    logical_graph_size_limit: str | None = None,
    preview_ontology: bool = False,
) -> dict[str, Any]:
    """Execute a Cypher query via `relate query --mode envelope` and parse JSON output."""
    cmd = [
        "relate",
        "query",
        "--database",
        str(db_path),
        "--mode",
        "envelope",
        "--max-rows",
        str(max_rows),
    ]
    if read_only:
        cmd.append("--read-only")
    if logical_graph_size_limit:
        cmd.extend(["--logical-graph-size-limit", logical_graph_size_limit])
    if params:
        for k, v in params.items():
            # Pass JSON-encoded or scalar value cleanly for --param
            if isinstance(v, (dict, list, bool)):
                val_str = json.dumps(v)
            elif isinstance(v, str):
                val_str = json.dumps(v)
            else:
                val_str = str(v)
            cmd.extend(["--param", f"{k}={val_str}"])
    cmd.append(cypher)

    env = os.environ.copy()
    if preview_ontology:
        env["RELATE_PREVIEW"] = "ontology"

    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )
    stdout = proc.stdout.strip()
    if proc.returncode != 0:
        raise RuntimeError(
            f"relate CLI exited {proc.returncode}: {proc.stderr.strip() or stdout}"
        )
    if not stdout:
        return {"columns": [], "columnTypes": [], "rows": [], "truncated": False}

    # Envelope mode prints one JSON object per statement (or newline-separated envelopes).
    lines = [line for line in stdout.splitlines() if line.strip()]
    if len(lines) == 1:
        return json.loads(lines[0])
    return {"envelopes": [json.loads(line) for line in lines]}


def inspect_schema(db_path: str | Path) -> dict[str, Any]:
    """Inspect ontology (if set) and fall back to live Relate schema discovery."""
    p = Path(db_path)
    if not p.exists():
        return {"exists": False, "path": str(p)}

    ontology = None
    try:
        ont_res = run_cli_envelope(
            p,
            "CALL db.ontology.get()",
            read_only=True,
            preview_ontology=True,
        )
        rows = ont_res.get("rows", [])
        if rows:
            ontology = rows[0][0] if isinstance(rows[0], list) else rows[0]
    except Exception:
        ontology = None

    labels_env = run_cli_envelope(
        p,
        "MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS count ORDER BY count DESC LIMIT 100",
        read_only=True,
    )
    rels_env = run_cli_envelope(
        p,
        "MATCH ()-[r]->() RETURN type(r) AS relType, count(*) AS count ORDER BY count DESC LIMIT 100",
        read_only=True,
    )
    node_props_env = run_cli_envelope(
        p,
        "CALL db.schema.nodeTypeProperties()",
        read_only=True,
    )
    indexes_env = run_cli_envelope(p, "SHOW INDEXES", read_only=True)

    return {
        "exists": True,
        "path": str(p),
        "size_bytes": p.stat().st_size,
        "ontology": ontology,
        "labels": labels_env.get("rows", []),
        "relationships": rels_env.get("rows", []),
        "node_properties": node_props_env.get("rows", []),
        "indexes": indexes_env.get("rows", []),
    }


def reset_store(db_path: str | Path) -> Path:
    """Delete an existing .rl store file (and any sidecar WAL) for clean regeneration."""
    p = Path(db_path)
    for candidate in [p, Path(f"{p}.wal"), Path(f"{p}-wal")]:
        if candidate.exists():
            candidate.unlink()
    p.parent.mkdir(parents=True, exist_ok=True)
    return p

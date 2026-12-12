"""Unit and live-server integration tests for Phase 1B RelateGraphClient & SingleWriterCoordinator."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import multiprocessing
from pathlib import Path
import subprocess
import threading
import time
from typing import Any

import httpx
import pytest

from backend.relate_client import (
    CypherStatement,
    ManagedRelateServer,
    RelateAuthError,
    RelateClientConfig,
    RelateConflictError,
    RelateConnectionError,
    RelateGraphClient,
    RelateQueryError,
    RelateTimeoutError,
    RelateTransactionError,
    SingleWriterCoordinator,
    TransactionState,
    WriterLockTimeoutError,
    compute_idempotency_key,
)


# ---------------------------------------------------------------------------
# Multiprocessing worker (must be top-level for "spawn" pickling)
# ---------------------------------------------------------------------------


def _mp_increment_worker(
    base_url: str,
    username: str,
    password: str,
    lock_path: str,
    worker_id: int,
    iterations: int,
) -> list[bool]:
    cfg = RelateClientConfig(
        base_url=base_url,
        username=username,
        password=password,
        writer_lock_path=Path(lock_path),
        writer_lock_timeout_seconds=15.0,
    )
    outcomes: list[bool] = []
    with RelateGraphClient(cfg) as client:
        for i in range(iterations):
            key = compute_idempotency_key("mp_inc", {"worker": worker_id, "iter": i})
            res = client.execute_idempotent_write(
                key,
                [
                    CypherStatement(
                        "MATCH (c:Counter {id: 'shared'}) SET c.val = c.val + 1 RETURN c.val AS val"
                    )
                ],
                operation="mp_inc",
            )
            outcomes.append(res.applied)
    return outcomes


# ---------------------------------------------------------------------------
# Unit Tests (MockTransport / Local Lock / State Machine)
# ---------------------------------------------------------------------------


def test_compute_idempotency_key_is_deterministic() -> None:
    k1 = compute_idempotency_key("upsert_signal", {"b": 2, "a": 1})
    k2 = compute_idempotency_key("upsert_signal", {"a": 1, "b": 2})
    k3 = compute_idempotency_key("upsert_signal", {"a": 1, "b": 3})
    assert k1 == k2
    assert k1 != k3
    assert k1.startswith("upsert_signal:")


def test_auth_header_from_token_file(tmp_path: Path) -> None:
    token_file = tmp_path / "live.auth-token"
    token_file.write_text("relate:tok123\n", encoding="utf-8")
    cfg = RelateClientConfig(auth_token_path=token_file)
    hdr = cfg.resolved_auth_header()
    assert hdr is not None and hdr.startswith("Basic ")


def test_read_only_client_refuses_writes(tmp_path: Path) -> None:
    cfg = RelateClientConfig(read_only=True, writer_lock_path=tmp_path / "w.lock")
    with RelateGraphClient(cfg) as client:
        with pytest.raises(RelateTransactionError):
            client.execute_write(["CREATE (:Never {id: 1})"])
        with pytest.raises(RelateTransactionError):
            client.execute_idempotent_write("k1", ["CREATE (:Never {id: 1})"])


def test_writer_lock_timeout_across_threads(tmp_path: Path) -> None:
    lock_path = tmp_path / "shared.coord.lock"
    coord_a = SingleWriterCoordinator(lock_path, default_timeout_seconds=1.0)
    coord_b = SingleWriterCoordinator(lock_path, default_timeout_seconds=0.1)

    entered = threading.Event()
    release = threading.Event()

    def hold_lock() -> None:
        with coord_a.acquire_write_lease():
            entered.set()
            release.wait(timeout=2.0)

    t = threading.Thread(target=hold_lock)
    t.start()
    assert entered.wait(timeout=1.0)
    try:
        # In the same process, RLock blocks coord_b on a different thread until timeout.
        with pytest.raises(WriterLockTimeoutError):
            with coord_b.acquire_write_lease(timeout_seconds=0.05):
                pass
    finally:
        release.set()
        t.join(timeout=2.0)


def test_commit_timeout_marks_transaction_uncertain_and_does_not_retry_raw_write(tmp_path: Path) -> None:
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.url.path == "/db/neo4j/query/v2/tx":
            return httpx.Response(201, json={"transaction": {"id": "tx-mock-1", "expires": "2099-01-01T00:00:00Z"}})
        if request.url.path == "/db/neo4j/query/v2/tx/tx-mock-1":
            return httpx.Response(200, json={"data": {"fields": [], "values": []}, "counters": {"nodes_created": 1}})
        if request.url.path == "/db/neo4j/query/v2/tx/tx-mock-1/commit":
            raise httpx.ReadTimeout("commit read timed out", request=request)
        return httpx.Response(404, json={})

    http = httpx.Client(base_url="http://mock.relate", transport=httpx.MockTransport(handler))
    cfg = RelateClientConfig(
        base_url="http://mock.relate",
        writer_lock_path=tmp_path / "mock.lock",
        max_retries=2,
    )
    client = RelateGraphClient(cfg, http_client=http)

    tx = client.transaction(write=True)
    tx.begin()
    tx.execute("CREATE (:NonIdem {id: 1})")
    with pytest.raises(RelateTimeoutError) as exc_info:
        tx.commit()

    assert tx.state == TransactionState.UNCERTAIN
    assert exc_info.value.tx_state == TransactionState.UNCERTAIN
    # Only one commit attempt happened (no blind retry of non-idempotent tx)
    assert calls.count(("POST", "/db/neo4j/query/v2/tx/tx-mock-1/commit")) == 1
    http.close()


def test_execute_timeout_triggers_rollback_and_aborts_cleanly(tmp_path: Path) -> None:
    rolled_back = {"deleted": False}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/db/neo4j/query/v2/tx":
            return httpx.Response(201, json={"transaction": {"id": "tx-rb-1", "expires": "2099-01-01T00:00:00Z"}})
        if request.method == "POST" and request.url.path == "/db/neo4j/query/v2/tx/tx-rb-1":
            raise httpx.ReadTimeout("statement timed out", request=request)
        if request.method == "DELETE" and request.url.path == "/db/neo4j/query/v2/tx/tx-rb-1":
            rolled_back["deleted"] = True
            return httpx.Response(202, json={})
        return httpx.Response(404, json={})

    http = httpx.Client(base_url="http://mock.relate", transport=httpx.MockTransport(handler))
    cfg = RelateClientConfig(base_url="http://mock.relate", writer_lock_path=tmp_path / "rb.lock")
    client = RelateGraphClient(cfg, http_client=http)

    tx = client.transaction(write=True)
    tx.begin()
    with pytest.raises(RelateTimeoutError) as exc_info:
        tx.execute("CREATE (:Temp {id: 1})")

    assert rolled_back["deleted"] is True
    assert tx.state == TransactionState.ABORTED
    assert exc_info.value.tx_state == TransactionState.ABORTED
    # Exiting context / calling rollback again is safe
    tx.rollback()
    http.close()


def test_idempotent_write_recovers_without_duplication_after_uncertain_commit(tmp_path: Path) -> None:
    """Simulate commit timeout *after* server committed attempt 1; retry must deduplicate."""
    state: dict[str, Any] = {
        "schema_created": False,
        "idem_records": set(),
        "nodes_created": 0,
        "tx_seq": 0,
        "open_txs": {},
        "fail_first_commit": True,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "POST" and path == "/db/neo4j/query/v2/tx":
            state["tx_seq"] += 1
            tx_id = f"tx-{state['tx_seq']}"
            state["open_txs"][tx_id] = {"creates": 0, "idem_key": None}
            return httpx.Response(201, json={"transaction": {"id": tx_id, "expires": "2099-01-01T00:00:00Z"}})

        if request.method == "POST" and path.startswith("/db/neo4j/query/v2/tx/") and not path.endswith("/commit"):
            tx_id = path.rsplit("/", 1)[-1]
            body = json.loads(request.content.decode("utf-8"))
            stmt = body["statement"]
            params = body.get("parameters") or {}

            if "CREATE CONSTRAINT" in stmt:
                state["schema_created"] = True
                return httpx.Response(200, json={"data": {"fields": [], "values": []}, "counters": {}})
            if "MATCH (r:_IdempotencyRecord" in stmt:
                key = params["key"]
                rows = [["committed", "add_obs", "2026-12-04T00:00:00Z"]] if key in state["idem_records"] else []
                return httpx.Response(
                    200,
                    json={"data": {"fields": ["status", "operation", "created_at"], "values": rows}},
                )
            if "CREATE (:_IdempotencyRecord" in stmt:
                state["open_txs"][tx_id]["idem_key"] = params["key"]
                return httpx.Response(200, json={"data": {"fields": [], "values": []}, "counters": {"nodes_created": 1}})
            if "CREATE (:Observation" in stmt:
                state["open_txs"][tx_id]["creates"] += 1
                return httpx.Response(200, json={"data": {"fields": [], "values": []}, "counters": {"nodes_created": 1}})
            return httpx.Response(200, json={"data": {"fields": [], "values": []}})

        if request.method == "POST" and path.endswith("/commit"):
            tx_id = path.split("/")[-2]
            tx_buf = state["open_txs"].pop(tx_id)
            # Commit succeeds on server!
            state["nodes_created"] += tx_buf["creates"]
            if tx_buf["idem_key"]:
                state["idem_records"].add(tx_buf["idem_key"])
            # Simulate dropped response on first mutation commit
            if tx_buf["creates"] > 0 and state["fail_first_commit"]:
                state["fail_first_commit"] = False
                raise httpx.ReadTimeout("lost commit ACK", request=request)
            return httpx.Response(200, json={"bookmarks": []})

        if request.method == "DELETE":
            tx_id = path.rsplit("/", 1)[-1]
            state["open_txs"].pop(tx_id, None)
            return httpx.Response(202, json={})

        return httpx.Response(404, json={})

    http = httpx.Client(base_url="http://mock.relate", transport=httpx.MockTransport(handler))
    cfg = RelateClientConfig(
        base_url="http://mock.relate",
        writer_lock_path=tmp_path / "idem.lock",
        max_retries=2,
        retry_backoff_seconds=0.01,
    )
    client = RelateGraphClient(cfg, http_client=http)

    idem_key = compute_idempotency_key("add_obs", {"id": "obs_1"})
    res = client.execute_idempotent_write(
        idem_key,
        [CypherStatement("CREATE (:Observation {id: 'obs_1'})")],
        operation="add_obs",
    )

    assert res.deduplicated is True
    assert res.applied is False
    assert res.attempts == 2
    assert state["nodes_created"] == 1
    http.close()


# ---------------------------------------------------------------------------
# Integration Tests Against Actual `relate serve`
# ---------------------------------------------------------------------------


@pytest.fixture()
def live_relate_server(tmp_path: Path) -> ManagedRelateServer:
    db_dir = tmp_path / "live_dir"
    srv = ManagedRelateServer(db_dir, username="tester", password="pw-secret")
    srv.start()
    try:
        yield srv
    finally:
        srv.stop()


def test_integration_auth_and_discovery(live_relate_server: ManagedRelateServer) -> None:
    bad_cfg = RelateClientConfig(
        base_url=live_relate_server.base_url,
        username="tester",
        password="wrong-password",
    )
    with RelateGraphClient(bad_cfg) as bad_client:
        health = bad_client.health()
        assert "query" in health
        with pytest.raises(RelateAuthError):
            bad_client.query_read("RETURN 1 AS n")

    with RelateGraphClient(live_relate_server.client_config()) as good_client:
        res = good_client.query_read("RETURN $x AS val", {"x": 42})
        assert res.rows == [{"val": 42}]


def test_integration_transaction_commit_and_rollback(live_relate_server: ManagedRelateServer) -> None:
    with RelateGraphClient(live_relate_server.client_config()) as client:
        # 1. Explicit begin / execute / commit
        tx = client.transaction(write=True)
        tx.begin()
        assert tx.state == TransactionState.OPEN
        res = tx.execute("CREATE (n:Item {id: $id, v: 10}) RETURN n.id AS id", {"id": "item_1"})
        assert res.rows == [{"id": "item_1"}]
        tx.commit()
        assert tx.state == TransactionState.COMMITTED

        # 2. Explicit rollback discards uncommitted writes
        tx_rb = client.transaction(write=True)
        tx_rb.begin()
        tx_rb.execute("CREATE (:Item {id: 'item_rolled_back'})")
        tx_rb.rollback()
        assert tx_rb.state == TransactionState.ROLLED_BACK

        # 3. Context manager rollback on Python exception
        with pytest.raises(RuntimeError):
            with client.transaction(write=True) as ctx_tx:
                ctx_tx.execute("CREATE (:Item {id: 'item_ctx_fail'})")
                raise RuntimeError("boom")

        # 4. Invalid Cypher raises RelateQueryError & rolls back cleanly
        with pytest.raises(RelateQueryError):
            client.execute_write(["MATCH (n) THIS IS INVALID CYPHER"])

        check = client.query_read("MATCH (n:Item) RETURN n.id AS id ORDER BY id")
        assert check.rows == [{"id": "item_1"}]


def test_integration_concurrent_reads_and_live_cli_reader(live_relate_server: ManagedRelateServer) -> None:
    with RelateGraphClient(live_relate_server.client_config()) as writer:
        writer.execute_write([
            CypherStatement("CREATE (:Signal {id: $id, tf: 'H1'})", {"id": f"sig_{i}"})
            for i in range(10)
        ])

    # 12 concurrent HTTP readers
    def read_once(idx: int) -> int:
        with RelateGraphClient(live_relate_server.client_config(read_only=True)) as reader:
            res = reader.query_read("MATCH (s:Signal) RETURN count(s) AS cnt")
            return int(res.rows[0]["cnt"])

    with ThreadPoolExecutor(max_workers=12) as pool:
        counts = list(pool.map(read_once, range(24)))
    assert counts == [10] * 24

    # External CLI reader with --read-only=live tailing WAL alongside active serve
    cli = subprocess.run(
        [
            "relate",
            "query",
            "--database",
            str(live_relate_server.database_path),
            "--read-only=live",
            "--json",
            "-c",
            "MATCH (s:Signal) RETURN count(s) AS cnt",
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    assert json.loads(cli.stdout)["data"] == [{"cnt": 10}]


def test_integration_conflict_detection_when_uncoordinated_vs_serialized_writes(
    live_relate_server: ManagedRelateServer,
) -> None:
    with RelateGraphClient(live_relate_server.client_config()) as setup_client:
        setup_client.execute_write(["CREATE (:Counter {id: 'shared', val: 0})"])

    # 1. Raw uncoordinated concurrent transactions on the same node trigger OCC 42000 conflict
    raw_http = httpx.Client(base_url=live_relate_server.base_url, timeout=5.0)
    raw_client = RelateGraphClient(live_relate_server.client_config(), http_client=raw_http)
    tx1 = raw_client.transaction(write=False)  # intentionally uncoordinated to verify server OCC
    tx2 = raw_client.transaction(write=False)
    tx1.begin()
    tx2.begin()
    tx1.execute("MATCH (c:Counter {id: 'shared'}) SET c.val = 100")
    tx2.execute("MATCH (c:Counter {id: 'shared'}) SET c.val = 200")
    tx1.commit()
    with pytest.raises(RelateConflictError):
        tx2.commit()
    raw_http.close()

    # Reset counter to 0 via coordinated client
    with RelateGraphClient(live_relate_server.client_config()) as client:
        client.execute_write(["MATCH (c:Counter {id: 'shared'}) SET c.val = 0"])
        client.ensure_idempotency_schema()

    # 2. Cross-process concurrent writes through SingleWriterCoordinator succeed with zero conflicts
    cfg = live_relate_server.client_config()
    ctx = multiprocessing.get_context("spawn")
    workers = 4
    iters = 5
    with ctx.Pool(processes=workers) as pool:
        results = pool.starmap(
            _mp_increment_worker,
            [
                (
                    cfg.base_url,
                    cfg.username,
                    cfg.password,
                    str(cfg.resolved_writer_lock_path()),
                    w,
                    iters,
                )
                for w in range(workers)
            ],
        )

    assert all(all(worker_res) for worker_res in results)

    with RelateGraphClient(cfg) as verifier:
        final = verifier.query_read("MATCH (c:Counter {id: 'shared'}) RETURN c.val AS val")
        assert final.rows == [{"val": workers * iters}]


def test_integration_connection_recovery_and_idempotent_retry(
    live_relate_server: ManagedRelateServer,
) -> None:
    cfg = live_relate_server.client_config(
        max_retries=1,
        retry_backoff_seconds=0.05,
        connect_timeout_seconds=0.5,
        timeout_seconds=2.0,
    )
    key = compute_idempotency_key("ingest_signal", {"id": "sig_recover_1"})
    stmt = CypherStatement("CREATE (:RecoveredSignal {id: $id})", {"id": "sig_recover_1"})

    with RelateGraphClient(cfg) as client:
        first = client.execute_idempotent_write(key, [stmt], operation="ingest_signal")
        assert first.applied is True
        assert first.deduplicated is False

    # Simulate server restart / connection interruption on the same directory store
    live_relate_server.stop()
    with RelateGraphClient(cfg) as down_client:
        assert down_client.is_healthy() is False
        with pytest.raises(RelateConnectionError):
            down_client.query_read("RETURN 1", max_retries=0)

    # Bring relate serve back up on the same port and directory store
    live_relate_server.start()
    with RelateGraphClient(cfg) as recovered_client:
        assert recovered_client.is_healthy() is True
        # Retrying the same idempotency key after recovery must NOT duplicate the node
        retry_res = recovered_client.execute_idempotent_write(key, [stmt], operation="ingest_signal")
        assert retry_res.applied is False
        assert retry_res.deduplicated is True

        count_res = recovered_client.query_read("MATCH (n:RecoveredSignal) RETURN count(n) AS cnt")
        assert count_res.rows == [{"cnt": 1}]

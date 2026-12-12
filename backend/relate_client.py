"""Dedicated Relate v1.2.0 repository/client, single-writer coordinator, and managed server wrapper.

Deployment Topology & Single-Writer Guarantee
--------------------------------------------
Relate v1.2.0 acquires an exclusive process-level writer lock (``.cypherlite.writer``)
on its store directory when opened writable by ``relate serve``. Inside ``relate serve``,
concurrent overlapping write transactions are checked via Optimistic Concurrency Control
(OCC) and conflicting commits fail with HTTP 400 (error code ``42000``: ``write-write conflict``).

To eliminate write-write conflicts across both threads *and* multiple FastAPI/Uvicorn worker
processes on the same host, ``SingleWriterCoordinator`` enforces a two-tier lock:

1. **Intra-process serialization:** A process-local ``threading.RLock`` serializes all threads
   and async worker tasks inside a single Python process.
2. **Cross-process OS lock:** An advisory exclusive file lock (``fcntl.flock``) on a shared
   coordinator lock file (``writer_lock_path``) serializes all local FastAPI/worker processes
   before any write transaction begins and holds the lease until commit or rollback finishes.

**Deployment constraint:** An in-process lock/queue alone is *not* sufficient when running
multiple Uvicorn workers. With ``SingleWriterCoordinator`` backed by ``fcntl.flock``, multi-worker
deployments on a **single host sharing local disk** are safely serialized. Across **multiple hosts
or separate containers**, either route all mutations through **one dedicated writer service/worker**
or supply a distributed ``WriterLockBackend`` implementation (e.g., Redis lease in Phase 3+).
"""

from __future__ import annotations

import base64
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import fcntl
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
from typing import Any, Protocol
import uuid

import httpx


# ---------------------------------------------------------------------------
# Exceptions & Transaction State
# ---------------------------------------------------------------------------


class TransactionState(str, Enum):
    """Explicit lifecycle state for managed Relate HTTP transactions."""

    NEW = "new"
    OPEN = "open"
    COMMITTING = "committing"
    COMMITTED = "committed"
    ROLLED_BACK = "rolled_back"
    ABORTED = "aborted"
    UNCERTAIN = "uncertain"


class RelateError(Exception):
    """Base exception for all Relate client and coordinator failures."""


class RelateConnectionError(RelateError):
    """Raised when relate serve is unreachable or drops the connection mid-operation."""

    def __init__(self, message: str, *, tx_state: TransactionState | None = None) -> None:
        super().__init__(message)
        self.tx_state = tx_state


class RelateTimeoutError(RelateError):
    """Raised when an HTTP request or transaction operation exceeds its timeout."""

    def __init__(self, message: str, *, tx_state: TransactionState | None = None) -> None:
        super().__init__(message)
        self.tx_state = tx_state


class RelateAuthError(RelateError):
    """Raised on HTTP 401/403 authentication or authorization failure."""


class RelateConflictError(RelateError):
    """Raised on OCC write-write conflict (42000), lock conflict, or HTTP 429 capacity cap."""

    def __init__(self, message: str, *, code: str | None = None, tx_state: TransactionState | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.tx_state = tx_state


class RelateQueryError(RelateError):
    """Raised when Relate rejects a Cypher statement or constraint violation."""

    def __init__(self, message: str, *, code: str | None = None, tx_state: TransactionState | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.tx_state = tx_state


class RelateTransactionError(RelateError):
    """Raised on invalid transaction state transitions."""


class WriterLockTimeoutError(RelateError):
    """Raised when SingleWriterCoordinator cannot acquire the global write lease in time."""


# ---------------------------------------------------------------------------
# Configuration & Value Types
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CypherStatement:
    """Parameterized Cypher statement."""

    statement: str
    parameters: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class QueryResult:
    """Normalized result envelope returned by Relate HTTP Query API v2."""

    fields: list[str]
    values: list[list[Any]]
    rows: list[dict[str, Any]]
    counters: dict[str, int]
    timings: dict[str, Any]
    bookmarks: list[str]
    plan_cache: str | None = None


@dataclass(frozen=True)
class IdempotentWriteResult:
    """Outcome of an idempotent write batch."""

    idempotency_key: str
    applied: bool
    deduplicated: bool
    results: list[QueryResult]
    state: TransactionState
    attempts: int


@dataclass(frozen=True)
class RelateClientConfig:
    """Connection, authentication, retry, and lock configuration for RelateGraphClient."""

    base_url: str = "http://127.0.0.1:7474"
    database: str = "neo4j"
    username: str | None = None
    password: str | None = None
    auth_token_path: Path | None = None
    timeout_seconds: float = 10.0
    connect_timeout_seconds: float = 3.0
    max_retries: int = 2
    retry_backoff_seconds: float = 0.15
    writer_lock_path: Path | None = None
    writer_lock_timeout_seconds: float = 15.0
    read_only: bool = False

    def resolved_auth_header(self) -> str | None:
        """Build an HTTP Basic Authorization header from explicit creds or .auth-token file."""
        if self.username is not None and self.password is not None:
            raw = f"{self.username}:{self.password}".encode("utf-8")
            return "Basic " + base64.b64encode(raw).decode("ascii")
        if self.auth_token_path and self.auth_token_path.exists():
            token = self.auth_token_path.read_text(encoding="utf-8").strip()
            if ":" in token:
                raw = token.encode("utf-8")
                return "Basic " + base64.b64encode(raw).decode("ascii")
            return f"Basic {token}"
        return None

    def resolved_writer_lock_path(self) -> Path:
        """Return the shared lock path for host-wide writer serialization."""
        if self.writer_lock_path is not None:
            return Path(self.writer_lock_path)
        digest = hashlib.sha256(f"{self.base_url}|{self.database}".encode("utf-8")).hexdigest()[:12]
        return Path("/tmp") / f"relate_writer_{digest}.coord.lock"


def compute_idempotency_key(operation: str, payload: Any) -> str:
    """Compute a deterministic SHA-256 idempotency key from an operation name and payload."""
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    digest = hashlib.sha256(f"{operation}:{canonical}".encode("utf-8")).hexdigest()
    return f"{operation}:{digest}"


# ---------------------------------------------------------------------------
# SingleWriterCoordinator (Intra-Process + Cross-Process OS File Lock)
# ---------------------------------------------------------------------------


class WriterLockBackend(Protocol):
    """Protocol for pluggable single-writer lock backends (local flock or future Redis lease)."""

    def acquire(self, timeout_seconds: float) -> str:
        """Acquire exclusive writer lease and return an owner token."""
        ...

    def release(self, token: str) -> None:
        """Release the previously acquired exclusive writer lease."""
        ...


class FileSystemWriterLock:
    """Two-tier writer lock: process-local RLock + OS-level fcntl.flock across local processes."""

    def __init__(self, lock_path: Path, poll_interval_seconds: float = 0.01) -> None:
        self.lock_path = Path(lock_path)
        self.poll_interval_seconds = poll_interval_seconds
        self._thread_lock = threading.RLock()
        self._lock_depth = 0
        self._fd: int | None = None
        self._active_token: str | None = None

    def acquire(self, timeout_seconds: float) -> str:
        """Acquire both the intra-process thread lock and exclusive OS flock within timeout."""
        deadline = time.monotonic() + max(0.0, timeout_seconds)
        acquired_thread = self._thread_lock.acquire(timeout=max(0.0, timeout_seconds))
        if not acquired_thread:
            raise WriterLockTimeoutError(
                f"Timed out after {timeout_seconds:.2f}s waiting for local thread writer lock."
            )

        try:
            if self._lock_depth == 0:
                self.lock_path.parent.mkdir(parents=True, exist_ok=True)
                fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o600)
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            os.close(fd)
                            raise WriterLockTimeoutError(
                                f"Timed out after {timeout_seconds:.2f}s waiting for cross-process "
                                f"writer lock at {self.lock_path}."
                            )
                        time.sleep(self.poll_interval_seconds)

                token = f"pid={os.getpid()}:tid={threading.get_ident()}:{uuid.uuid4().hex[:8]}"
                os.ftruncate(fd, 0)
                os.lseek(fd, 0, os.SEEK_SET)
                os.write(fd, f"{token}\n".encode("utf-8"))
                self._fd = fd
                self._active_token = token

            self._lock_depth += 1
            assert self._active_token is not None
            return self._active_token
        except Exception:
            self._thread_lock.release()
            raise

    def release(self, token: str) -> None:
        """Release the exclusive OS flock and intra-process thread lock."""
        try:
            if self._lock_depth <= 0 or token != self._active_token:
                raise RelateTransactionError("Attempted to release an unheld or mismatched writer lease.")
            self._lock_depth -= 1
            if self._lock_depth == 0 and self._fd is not None:
                fd = self._fd
                self._fd = None
                self._active_token = None
                try:
                    fcntl.flock(fd, fcntl.LOCK_UN)
                finally:
                    os.close(fd)
        finally:
            self._thread_lock.release()


@dataclass(frozen=True)
class WriteLease:
    """Represents an active exclusive writer lease."""

    token: str
    acquired_at: float
    lock_description: str


class SingleWriterCoordinator:
    """Serializes all Relate mutations across threads and local OS processes.

    FastAPI worker pools (e.g., ``uvicorn --workers N``) share ``lock_path`` on the
    same host so only one worker executes a write transaction at a time.
    """

    def __init__(
        self,
        lock_path: Path | None = None,
        *,
        default_timeout_seconds: float = 15.0,
        backend: WriterLockBackend | None = None,
    ) -> None:
        if backend is not None:
            self._backend = backend
            self.lock_description = type(backend).__name__
        else:
            resolved_path = Path(lock_path) if lock_path else Path("/tmp/relate_writer.coord.lock")
            self._backend = FileSystemWriterLock(resolved_path)
            self.lock_description = str(resolved_path)
        self.default_timeout_seconds = default_timeout_seconds
        self._metrics_lock = threading.Lock()
        self.total_acquisitions = 0
        self.total_timeouts = 0

    @contextmanager
    def acquire_write_lease(self, timeout_seconds: float | None = None) -> Iterator[WriteLease]:
        """Context manager acquiring and releasing the exclusive writer lease."""
        timeout = self.default_timeout_seconds if timeout_seconds is None else timeout_seconds
        try:
            token = self._backend.acquire(timeout)
        except WriterLockTimeoutError:
            with self._metrics_lock:
                self.total_timeouts += 1
            raise

        with self._metrics_lock:
            self.total_acquisitions += 1
        lease = WriteLease(token=token, acquired_at=time.monotonic(), lock_description=self.lock_description)
        try:
            yield lease
        finally:
            self._backend.release(token)


# ---------------------------------------------------------------------------
# HTTP Response Parsing & Error Translation
# ---------------------------------------------------------------------------


def _parse_query_result(payload: dict[str, Any]) -> QueryResult:
    data = payload.get("data") or {}
    fields = list(data.get("fields") or [])
    values = list(data.get("values") or [])
    rows = [dict(zip(fields, row)) for row in values]
    return QueryResult(
        fields=fields,
        values=values,
        rows=rows,
        counters=dict(payload.get("counters") or {}),
        timings=dict(payload.get("timings") or {}),
        bookmarks=list(payload.get("bookmarks") or []),
        plan_cache=payload.get("planCache"),
    )


def _extract_error_detail(resp: httpx.Response) -> tuple[str | None, str]:
    try:
        body = resp.json()
    except Exception:
        return None, resp.text.strip() or f"HTTP {resp.status_code}"
    errors = body.get("errors")
    if isinstance(errors, list) and errors:
        first = errors[0]
        return first.get("code"), str(first.get("message") or body)
    if isinstance(body, dict) and "error" in body:
        err = body["error"]
        if isinstance(err, dict):
            return err.get("code"), str(err.get("message") or err)
        return None, str(err)
    return None, json.dumps(body)


def _raise_for_http_error(resp: httpx.Response, *, tx_state: TransactionState | None = None) -> None:
    code, msg = _extract_error_detail(resp)
    if resp.status_code in (401, 403):
        raise RelateAuthError(f"Relate authentication failed ({resp.status_code}): {msg}")
    if resp.status_code == 429 or (code == "42000" and "conflict" in msg.lower()) or "conflict" in msg.lower():
        raise RelateConflictError(f"Relate conflict ({resp.status_code}, {code}): {msg}", code=code, tx_state=tx_state)
    if resp.status_code >= 500:
        raise RelateConnectionError(
            f"Relate server error ({resp.status_code}, {code}): {msg}",
            tx_state=tx_state,
        )
    raise RelateQueryError(f"Relate rejected request ({resp.status_code}, {code}): {msg}", code=code, tx_state=tx_state)


# ---------------------------------------------------------------------------
# Explicit Managed Transaction
# ---------------------------------------------------------------------------


class RelateTransaction:
    """Explicit HTTP Query API v2 transaction with begin/execute/commit/rollback & state tracking."""

    def __init__(
        self,
        client: "RelateGraphClient",
        *,
        write: bool = False,
        lock_timeout_seconds: float | None = None,
    ) -> None:
        self._client = client
        self.write = write
        self._lock_timeout_seconds = lock_timeout_seconds
        self._lease_cm: Any = None
        self.tx_id: str | None = None
        self.expires: str | None = None
        self.state: TransactionState = TransactionState.NEW

    def __enter__(self) -> "RelateTransaction":
        self.begin()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        try:
            if self.state == TransactionState.OPEN:
                if exc_type is None:
                    self.commit()
                else:
                    self._best_effort_rollback()
        finally:
            self._release_lease()

    def _release_lease(self) -> None:
        if self._lease_cm is not None:
            cm = self._lease_cm
            self._lease_cm = None
            cm.__exit__(None, None, None)

    def _best_effort_rollback(self) -> None:
        if self.state != TransactionState.OPEN or not self.tx_id:
            return
        try:
            self.rollback()
        except RelateError:
            # Server may have timed out or dropped the connection; mark uncertain/aborted cleanly.
            if self.state == TransactionState.OPEN:
                self.state = TransactionState.ABORTED

    def begin(self) -> "RelateTransaction":
        """Acquire writer lease (if write=True) and open an explicit Relate transaction."""
        if self.state != TransactionState.NEW:
            raise RelateTransactionError(f"Cannot begin transaction in state {self.state.value}.")
        if self.write:
            self._client._assert_writable()
            self._lease_cm = self._client.coordinator.acquire_write_lease(self._lock_timeout_seconds)
            self._lease_cm.__enter__()

        try:
            resp = self._client._request("POST", self._client._tx_base_path, json_body={})
            if resp.status_code not in (200, 201):
                _raise_for_http_error(resp, tx_state=TransactionState.ABORTED)
            payload = resp.json()
            tx_meta = payload.get("transaction") or {}
            self.tx_id = tx_meta.get("id")
            self.expires = tx_meta.get("expires")
            if not self.tx_id:
                raise RelateQueryError("Relate begin transaction response did not include transaction.id.")
            self.state = TransactionState.OPEN
            return self
        except Exception:
            self.state = TransactionState.ABORTED
            self._release_lease()
            raise

    def execute(self, statement: str, parameters: dict[str, Any] | None = None) -> QueryResult:
        """Execute a Cypher statement inside this open transaction."""
        if self.state != TransactionState.OPEN or not self.tx_id:
            raise RelateTransactionError(f"Cannot execute statement when transaction state is {self.state.value}.")
        body: dict[str, Any] = {"statement": statement}
        if parameters:
            body["parameters"] = parameters

        try:
            resp = self._client._request("POST", f"{self._client._tx_base_path}/{self.tx_id}", json_body=body)
        except (RelateTimeoutError, RelateConnectionError) as exc:
            # Connection drop or timeout mid-statement: attempt server-side rollback so tx isn't left dangling.
            rollback_ok = self._try_delete_tx()
            self.state = TransactionState.ABORTED if rollback_ok else TransactionState.UNCERTAIN
            raise type(exc)(f"{exc} (tx {self.tx_id} state={self.state.value})", tx_state=self.state) from exc

        if resp.status_code != 200:
            self._try_delete_tx()
            self.state = TransactionState.ABORTED
            _raise_for_http_error(resp, tx_state=self.state)

        payload = resp.json()
        tx_meta = payload.get("transaction") or {}
        if tx_meta.get("expires"):
            self.expires = tx_meta["expires"]
        return _parse_query_result(payload)

    def commit(self) -> list[str]:
        """Commit this open transaction and release any held write lease."""
        if self.state != TransactionState.OPEN or not self.tx_id:
            raise RelateTransactionError(f"Cannot commit transaction in state {self.state.value}.")

        self.state = TransactionState.COMMITTING
        try:
            resp = self._client._request("POST", f"{self._client._tx_base_path}/{self.tx_id}/commit", json_body={})
        except (RelateTimeoutError, RelateConnectionError) as exc:
            # CRITICAL: A timeout or socket drop during commit leaves server commit outcome unknown.
            self.state = TransactionState.UNCERTAIN
            self._release_lease()
            raise type(exc)(
                f"{exc} during commit of tx {self.tx_id}; server outcome is UNCERTAIN.",
                tx_state=TransactionState.UNCERTAIN,
            ) from exc

        try:
            if resp.status_code != 200:
                self.state = TransactionState.ABORTED
                _raise_for_http_error(resp, tx_state=TransactionState.ABORTED)
            payload = resp.json()
            self.state = TransactionState.COMMITTED
            return list(payload.get("bookmarks") or [])
        finally:
            self._release_lease()

    def rollback(self) -> None:
        """Explicitly roll back this transaction and release any held write lease."""
        if self.state in (TransactionState.ROLLED_BACK, TransactionState.ABORTED):
            self._release_lease()
            return
        if self.state != TransactionState.OPEN or not self.tx_id:
            self._release_lease()
            raise RelateTransactionError(f"Cannot roll back transaction in state {self.state.value}.")

        try:
            resp = self._client._request("DELETE", f"{self._client._tx_base_path}/{self.tx_id}")
            if resp.status_code in (200, 202, 204, 404):
                self.state = TransactionState.ROLLED_BACK
                return
            self.state = TransactionState.UNCERTAIN
            _raise_for_http_error(resp, tx_state=TransactionState.UNCERTAIN)
        except (RelateTimeoutError, RelateConnectionError) as exc:
            self.state = TransactionState.UNCERTAIN
            raise type(exc)(
                f"{exc} during rollback of tx {self.tx_id}; server state UNCERTAIN.",
                tx_state=TransactionState.UNCERTAIN,
            ) from exc
        finally:
            self._release_lease()

    def _try_delete_tx(self) -> bool:
        if not self.tx_id:
            return True
        try:
            resp = self._client._request("DELETE", f"{self._client._tx_base_path}/{self.tx_id}")
            return resp.status_code in (200, 202, 204, 404)
        except RelateError:
            return False


# ---------------------------------------------------------------------------
# RelateGraphClient (Repository & HTTP Query API v2 Abstraction)
# ---------------------------------------------------------------------------


class RelateGraphClient:
    """Thread-safe HTTP Query API v2 repository client for a managed ``relate serve`` instance."""

    def __init__(
        self,
        config: RelateClientConfig | None = None,
        *,
        coordinator: SingleWriterCoordinator | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.config = config or RelateClientConfig()
        self.coordinator = coordinator or SingleWriterCoordinator(
            lock_path=self.config.resolved_writer_lock_path(),
            default_timeout_seconds=self.config.writer_lock_timeout_seconds,
        )
        self._owns_http_client = http_client is None
        if http_client is not None:
            self._http = http_client
        else:
            timeout = httpx.Timeout(
                timeout=self.config.timeout_seconds,
                connect=self.config.connect_timeout_seconds,
            )
            self._http = httpx.Client(base_url=self.config.base_url.rstrip("/"), timeout=timeout)

        self._schema_lock = threading.Lock()
        self._idempotency_schema_ready = False

    @property
    def _query_path(self) -> str:
        return f"/db/{self.config.database}/query/v2"

    @property
    def _tx_base_path(self) -> str:
        return f"/db/{self.config.database}/query/v2/tx"

    def close(self) -> None:
        """Close the underlying HTTP connection pool if owned by this client."""
        if self._owns_http_client:
            self._http.close()

    def __enter__(self) -> "RelateGraphClient":
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()

    def _assert_writable(self) -> None:
        if self.config.read_only:
            raise RelateTransactionError("Client is configured read_only=True; write operations are refused.")

    def _headers(self, *, json_content: bool = False) -> dict[str, str]:
        headers: dict[str, str] = {}
        auth = self.config.resolved_auth_header()
        if auth:
            headers["Authorization"] = auth
        if json_content:
            headers["Content-Type"] = "application/json"
        return headers

    def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: dict[str, Any] | None = None,
        include_auth: bool = True,
    ) -> httpx.Response:
        headers = self._headers(json_content=json_body is not None) if include_auth else {}
        try:
            return self._http.request(method, path, json=json_body, headers=headers)
        except httpx.TimeoutException as exc:
            raise RelateTimeoutError(f"Relate request {method} {path} timed out: {exc}") from exc
        except httpx.HTTPError as exc:
            raise RelateConnectionError(f"Relate connection error on {method} {path}: {exc}") from exc

    def health(self) -> dict[str, Any]:
        """Query the public ``GET /`` discovery document of ``relate serve``."""
        resp = self._request("GET", "/", include_auth=False)
        if resp.status_code != 200:
            _raise_for_http_error(resp)
        return dict(resp.json())

    def is_healthy(self) -> bool:
        """Return True if ``relate serve`` responds cleanly to discovery health check."""
        try:
            info = self.health()
            return "query" in info
        except RelateError:
            return False

    def query_read(
        self,
        statement: str,
        parameters: dict[str, Any] | None = None,
        *,
        max_retries: int | None = None,
    ) -> QueryResult:
        """Execute a read-only Cypher statement with automatic retry on transient connection/timeout errors."""
        body: dict[str, Any] = {"statement": statement}
        if parameters:
            body["parameters"] = parameters

        retries = self.config.max_retries if max_retries is None else max_retries
        last_exc: Exception | None = None
        for attempt in range(retries + 1):
            try:
                resp = self._request("POST", self._query_path, json_body=body)
                if resp.status_code != 200:
                    _raise_for_http_error(resp)
                return _parse_query_result(resp.json())
            except (RelateTimeoutError, RelateConnectionError) as exc:
                last_exc = exc
                if attempt < retries:
                    time.sleep(self.config.retry_backoff_seconds * (attempt + 1))
                    continue
                raise
        assert last_exc is not None
        raise last_exc

    def transaction(self, *, write: bool = False, lock_timeout_seconds: float | None = None) -> RelateTransaction:
        """Return a managed ``RelateTransaction`` context manager."""
        return RelateTransaction(self, write=write, lock_timeout_seconds=lock_timeout_seconds)

    def execute_write(
        self,
        statements: Sequence[CypherStatement | tuple[str, dict[str, Any]] | str],
        *,
        lock_timeout_seconds: float | None = None,
    ) -> list[QueryResult]:
        """Execute one or more write statements atomically under the SingleWriterCoordinator.

        Non-idempotent writes are NEVER retried automatically on uncertain commit outcomes.
        """
        normalized = self._normalize_statements(statements)
        with self.transaction(write=True, lock_timeout_seconds=lock_timeout_seconds) as tx:
            return [tx.execute(stmt.statement, stmt.parameters) for stmt in normalized]

    def ensure_idempotency_schema(self) -> None:
        """Ensure uniqueness constraint/index exists on ``:_IdempotencyRecord(key)``."""
        self._assert_writable()
        if self._idempotency_schema_ready:
            return
        with self._schema_lock:
            if self._idempotency_schema_ready:
                return
            with self.transaction(write=True) as tx:
                tx.execute(
                    "CREATE CONSTRAINT idem_key_uniq IF NOT EXISTS "
                    "FOR (r:_IdempotencyRecord) REQUIRE r.key IS UNIQUE"
                )
            self._idempotency_schema_ready = True

    def execute_idempotent_write(
        self,
        idempotency_key: str,
        statements: Sequence[CypherStatement | tuple[str, dict[str, Any]] | str],
        *,
        operation: str = "write",
        metadata: dict[str, Any] | None = None,
        max_retries: int | None = None,
        lock_timeout_seconds: float | None = None,
    ) -> IdempotentWriteResult:
        """Execute write statements at-most-once using an atomic in-transaction idempotency record.

        If a transient timeout, connection interruption, or conflict occurs (even during commit
        when server state is ``UNCERTAIN``), retrying checks ``:_IdempotencyRecord {key}`` inside
        the new transaction:
        - If the prior attempt committed on the server, mutations are skipped (``deduplicated=True``).
        - If the prior attempt rolled back, mutations execute once and commit atomically with the record.
        """
        if not idempotency_key or not idempotency_key.strip():
            raise ValueError("idempotency_key must be a non-empty string.")
        self._assert_writable()
        self.ensure_idempotency_schema()

        normalized = self._normalize_statements(statements)
        retries = self.config.max_retries if max_retries is None else max_retries
        meta_json = json.dumps(metadata or {}, sort_keys=True, default=str)

        last_exc: Exception | None = None
        for attempt in range(1, retries + 2):
            try:
                with self.transaction(write=True, lock_timeout_seconds=lock_timeout_seconds) as tx:
                    existing = tx.execute(
                        "MATCH (r:_IdempotencyRecord {key: $key}) "
                        "RETURN r.status AS status, r.operation AS operation, r.created_at AS created_at LIMIT 1",
                        {"key": idempotency_key},
                    )
                    if existing.rows:
                        return IdempotentWriteResult(
                            idempotency_key=idempotency_key,
                            applied=False,
                            deduplicated=True,
                            results=[],
                            state=TransactionState.COMMITTED,
                            attempts=attempt,
                        )

                    results = [tx.execute(stmt.statement, stmt.parameters) for stmt in normalized]
                    tx.execute(
                        """
                        CREATE (:_IdempotencyRecord {
                            key: $key,
                            status: 'committed',
                            operation: $operation,
                            created_at: $created_at,
                            metadata_json: $metadata_json
                        })
                        """,
                        {
                            "key": idempotency_key,
                            "operation": operation,
                            "created_at": datetime.now(timezone.utc).isoformat(),
                            "metadata_json": meta_json,
                        },
                    )
                return IdempotentWriteResult(
                    idempotency_key=idempotency_key,
                    applied=True,
                    deduplicated=False,
                    results=results,
                    state=TransactionState.COMMITTED,
                    attempts=attempt,
                )
            except (RelateTimeoutError, RelateConnectionError, RelateConflictError) as exc:
                last_exc = exc
                if attempt <= retries:
                    time.sleep(self.config.retry_backoff_seconds * attempt)
                    continue
                raise

        assert last_exc is not None
        raise last_exc

    @staticmethod
    def _normalize_statements(
        statements: Sequence[CypherStatement | tuple[str, dict[str, Any]] | str],
    ) -> list[CypherStatement]:
        out: list[CypherStatement] = []
        for item in statements:
            if isinstance(item, CypherStatement):
                out.append(item)
            elif isinstance(item, str):
                out.append(CypherStatement(statement=item))
            elif isinstance(item, tuple) and len(item) == 2:
                out.append(CypherStatement(statement=item[0], parameters=dict(item[1])))
            else:
                raise TypeError(f"Unsupported statement entry: {item!r}")
        return out


# ---------------------------------------------------------------------------
# Managed `relate serve` Process Lifecycle Helper
# ---------------------------------------------------------------------------


def find_free_loopback_port() -> int:
    """Allocate an ephemeral unused TCP port on 127.0.0.1."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


class ManagedRelateServer:
    """Lifecycle manager for a local ``relate serve`` subprocess bound to a directory store."""

    def __init__(
        self,
        database_path: str | Path,
        *,
        host: str = "127.0.0.1",
        http_port: int | None = None,
        bolt_port: int | None = None,
        username: str = "relate",
        password: str = "relate-dev",
        durability_mode: str = "full",
        tx_idle_timeout_secs: int = 60,
        max_open_transactions: int = 128,
        startup_timeout_seconds: float = 10.0,
    ) -> None:
        self.database_path = Path(database_path)
        self.host = host
        self.http_port = http_port if http_port is not None else find_free_loopback_port()
        self.bolt_port = bolt_port
        self.username = username
        self.password = password
        self.durability_mode = durability_mode
        self.tx_idle_timeout_secs = tx_idle_timeout_secs
        self.max_open_transactions = max_open_transactions
        self.startup_timeout_seconds = startup_timeout_seconds
        self.process: subprocess.Popen[str] | None = None

    @property
    def base_url(self) -> str:
        return f"http://{self.host}:{self.http_port}"

    def client_config(self, *, writer_lock_path: Path | None = None, **kwargs: Any) -> RelateClientConfig:
        """Build a matching RelateClientConfig for this managed server instance."""
        default_lock = self.database_path.parent / f".{self.database_path.name}.writer.coord.lock"
        return RelateClientConfig(
            base_url=self.base_url,
            username=self.username,
            password=self.password,
            writer_lock_path=writer_lock_path or default_lock,
            **kwargs,
        )

    def start(self) -> "ManagedRelateServer":
        """Start ``relate serve`` and wait until HTTP discovery responds."""
        if self.process is not None and self.process.poll() is None:
            return self
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        cmd = [
            "relate",
            "serve",
            "--database",
            str(self.database_path),
            "--host",
            self.host,
            "--http",
            str(self.http_port),
            "--auth",
            f"{self.username}:{self.password}",
            "--durability-mode",
            self.durability_mode,
            "--tx-idle-timeout-secs",
            str(self.tx_idle_timeout_secs),
            "--max-open-transactions",
            str(self.max_open_transactions),
        ]
        if self.bolt_port is not None:
            cmd.extend(["--bolt", str(self.bolt_port)])

        self.process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        deadline = time.monotonic() + self.startup_timeout_seconds
        probe_cfg = self.client_config(connect_timeout_seconds=0.5, timeout_seconds=1.0, max_retries=0)
        with RelateGraphClient(probe_cfg) as probe:
            while time.monotonic() < deadline:
                if self.process.poll() is not None:
                    stderr = self.process.stderr.read() if self.process.stderr else ""
                    raise RelateConnectionError(
                        f"relate serve exited prematurely ({self.process.returncode}): {stderr.strip()}"
                    )
                if probe.is_healthy():
                    return self
                time.sleep(0.05)

        self.stop()
        raise RelateTimeoutError(f"Timed out waiting for relate serve on {self.base_url}")

    def stop(self, timeout_seconds: float = 5.0) -> None:
        """Gracefully terminate ``relate serve`` so WAL checkpoints flush cleanly."""
        if self.process is None:
            return
        if self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=timeout_seconds)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=2.0)
        self.process = None

    def __enter__(self) -> "ManagedRelateServer":
        return self.start()

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.stop()

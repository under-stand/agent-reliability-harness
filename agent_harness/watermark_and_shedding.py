"""Contiguous prefix watermark recovery and exception-safe queue timeout load shedding.

Models two high-leverage distributed service reliability invariants:

1. **Contiguous Prefix Watermark Sync + Precomputed Binary Payload Fast-Path**:
   - Services that sync incremental feature/entity records via `updated_at >= watermark`
     suffer **silent permanent data loss** if a transient fetch failure occurs at timestamp
     `t = 102` while a later item in the same batch at `t = 103` succeeds and advances the
     watermark to `max(succeeded.updated_at) = 103`.
   - Advancing the watermark strictly to the **highest contiguous all-succeeded timestamp
     group**, paired with pre-fetch content-digest deduplication, soft-delete resurrection,
     and precomputed binary vector fast-loading (skipping expensive re-download / GPU
     inference when a valid `dim * 4`-byte little-endian float32 blob is already stored),
     guarantees **0 lost records** and **0 duplicate external downloads**.

2. **Exception-Safe Queue Observer & Explicit Timeout Contract (Anti-Double-Fault)**:
   - Under overload, RPC servers must shed stale queued requests with an explicit typed
     `StructuredTimeoutError(code="QUEUE_TIMEOUT")` rather than returning an ambiguous
     empty result (which callers misinterpret as "no risk / empty match").
   - Telemetry hooks (`QueueObserver`) executed on the timeout path must be fault-isolated:
     if an observer queries an unimplemented thread-pool metric and raises `RuntimeError`
     or `NotImplementedError`, that secondary fault must never mask the primary
     `StructuredTimeoutError` contract.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import json
import math
from pathlib import Path
import struct
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple


@dataclass(frozen=True)
class SyncRow:
    row_id: int
    digest: str
    updated_at: int
    is_deleted: bool = False
    precomputed_blob: Optional[bytes] = None


def pack_f32_le(values: Sequence[float]) -> bytes:
    return struct.pack(f"<{len(values)}f", *values)


def unpack_f32_le(blob: bytes, expected_dim: int) -> Optional[Tuple[float, ...]]:
    if len(blob) != expected_dim * 4:
        return None
    vals = struct.unpack(f"<{expected_dim}f", blob)
    if not all(math.isfinite(v) for v in vals):
        return None
    return vals


@dataclass
class VectorIndexState:
    dim: int
    active_vectors: Dict[str, Tuple[float, ...]] = field(default_factory=dict)
    deleted_digests: set[str] = field(default_factory=set)
    blob_fastpath_loads: int = 0
    external_downloads: int = 0


class IncrementalFeatureSyncer:
    """Incremental syncer comparing contiguous-prefix vs naive-max watermark advancement."""

    def __init__(
        self,
        dim: int,
        fetcher: Callable[[SyncRow], Tuple[float, ...]],
        strategy: str = "contiguous",
        initial_watermark: int = 0,
    ) -> None:
        if strategy not in ("contiguous", "naive_max"):
            raise ValueError(f"Unsupported strategy: {strategy}")
        self.state = VectorIndexState(dim=dim)
        self._fetcher = fetcher
        self.strategy = strategy
        self.watermark = initial_watermark

    def _ingest_row(self, row: SyncRow) -> bool:
        st = self.state
        if row.is_deleted:
            if row.digest in st.active_vectors or row.digest not in st.deleted_digests:
                st.deleted_digests.add(row.digest)
            return True

        # Pre-download short-circuit: resurrect soft-deleted or skip already-resident digest!
        if row.digest in st.active_vectors:
            st.deleted_digests.discard(row.digest)
            return True

        # Fast-path: load validated little-endian float32 binary blob directly (e.g. VARBINARY)
        if row.precomputed_blob is not None:
            vec = unpack_f32_le(row.precomputed_blob, st.dim)
            if vec is not None:
                st.active_vectors[row.digest] = vec
                st.deleted_digests.discard(row.digest)
                st.blob_fastpath_loads += 1
                return True

        # Fallback: external fetch + feature extraction (may raise transient IO error)
        try:
            vec_raw = self._fetcher(row)
        except Exception:
            return False

        if len(vec_raw) != st.dim or not all(math.isfinite(v) for v in vec_raw):
            return False
        st.external_downloads += 1
        st.active_vectors[row.digest] = tuple(float(v) for v in vec_raw)
        st.deleted_digests.discard(row.digest)
        return True

    def poll_once(self, table_rows: Iterable[SyncRow]) -> Dict[str, int]:
        candidates = sorted(
            (r for r in table_rows if r.updated_at >= self.watermark),
            key=lambda r: (r.updated_at, r.row_id),
        )
        if not candidates:
            return {"polled": 0, "succeeded": 0, "failed": 0, "watermark": self.watermark}

        group_stats: Dict[int, List[bool]] = {}
        succeeded = 0
        failed = 0
        max_succeeded_ts: Optional[int] = None

        for row in candidates:
            ok = self._ingest_row(row)
            group_stats.setdefault(row.updated_at, []).append(ok)
            if ok:
                succeeded += 1
                if max_succeeded_ts is None or row.updated_at > max_succeeded_ts:
                    max_succeeded_ts = row.updated_at
            else:
                failed += 1

        if self.strategy == "naive_max":
            if max_succeeded_ts is not None:
                self.watermark = max(self.watermark, max_succeeded_ts + 1)
        else:
            # Contiguous prefix watermark invariant:
            # Advance strictly across ascending timestamp groups that had ZERO failures.
            # Stop immediately at the first timestamp group with any failed item so the next
            # poll retries `updated_at >= failed_ts` while pre-fetch digest dedup skips
            # already-loaded items at `t > failed_ts` in O(1).
            next_wm = self.watermark
            for ts in sorted(group_stats.keys()):
                outcomes = group_stats[ts]
                if all(outcomes):
                    next_wm = ts + 1
                else:
                    break
            self.watermark = next_wm

        return {
            "polled": len(candidates),
            "succeeded": succeeded,
            "failed": failed,
            "watermark": self.watermark,
        }


class StructuredTimeoutError(Exception):
    """Explicit RPC timeout contract distinct from an empty/benign prediction result."""

    def __init__(self, code: str, queue_wait_ms: float, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.queue_wait_ms = queue_wait_ms


@dataclass
class QueueMetrics:
    dequeued_ok: int = 0
    timeout_shed_count: int = 0
    observer_fault_count: int = 0
    observed_wait_ms: List[float] = field(default_factory=list)


class LoadSheddingDispatcher:
    """RPC queue dispatcher with observer fault isolation and structured timeout errors."""

    def __init__(
        self,
        max_queue_wait_ms: float,
        on_timeout_observer: Optional[Callable[[float], None]] = None,
    ) -> None:
        if max_queue_wait_ms <= 0:
            raise ValueError("max_queue_wait_ms must be positive")
        self.max_queue_wait_ms = max_queue_wait_ms
        self._on_timeout_observer = on_timeout_observer
        self.metrics = QueueMetrics()

    def dispatch(
        self,
        enqueued_at_ms: float,
        now_ms: float,
        handler: Callable[[], Dict[str, object]],
    ) -> Dict[str, object]:
        wait_ms = max(0.0, now_ms - enqueued_at_ms)
        self.metrics.observed_wait_ms.append(wait_ms)

        if wait_ms > self.max_queue_wait_ms:
            self.metrics.timeout_shed_count += 1
            if self._on_timeout_observer is not None:
                try:
                    self._on_timeout_observer(wait_ms)
                except Exception:
                    # Isolate secondary observer/logging exceptions (e.g. unimplemented
                    # PriorityThreadManager::pendingTaskCountMax) so they NEVER turn a
                    # clean StructuredTimeoutError into an unhandled TApplicationException.
                    self.metrics.observer_fault_count += 1
            raise StructuredTimeoutError(
                code="QUEUE_TIMEOUT",
                queue_wait_ms=wait_ms,
                message=(
                    f"Request exceeded max queue wait "
                    f"({wait_ms:.2f} ms > {self.max_queue_wait_ms:.2f} ms)"
                ),
            )

        self.metrics.dequeued_ok += 1
        return handler()


def run_verification_demo() -> Dict[str, object]:
    """Compare naive_max vs contiguous watermark recovery under transient failure."""
    dim = 4
    rows = [
        SyncRow(1, "d_100_blob", 100, precomputed_blob=pack_f32_le((0.5, 0.5, 0.5, 0.5))),
        SyncRow(2, "d_101_a", 101),
        SyncRow(3, "d_102_flaky", 102),
        SyncRow(4, "d_103_ok", 103),
    ]

    def make_flaky_fetcher() -> Callable[[SyncRow], Tuple[float, ...]]:
        attempts: Dict[str, int] = {}

        def fetch(row: SyncRow) -> Tuple[float, ...]:
            cnt = attempts.get(row.digest, 0) + 1
            attempts[row.digest] = cnt
            if row.digest == "d_102_flaky" and cnt == 1:
                raise ConnectionError("transient download timeout")
            return (float(row.row_id), 0.25, -0.25, 1.0)

        return fetch

    naive = IncrementalFeatureSyncer(dim=dim, fetcher=make_flaky_fetcher(), strategy="naive_max")
    naive.poll_once(rows)
    naive.poll_once(rows)

    contig = IncrementalFeatureSyncer(dim=dim, fetcher=make_flaky_fetcher(), strategy="contiguous")
    contig.poll_once(rows)
    contig.poll_once(rows)

    def broken_threadpool_observer(_wait_ms: float) -> None:
        raise NotImplementedError("PriorityThreadManager.pendingTaskCountMax not implemented")

    dispatcher = LoadSheddingDispatcher(
        max_queue_wait_ms=50.0,
        on_timeout_observer=broken_threadpool_observer,
    )
    caught_code = None
    try:
        dispatcher.dispatch(enqueued_at_ms=0.0, now_ms=85.0, handler=lambda: {"hits": []})
    except StructuredTimeoutError as exc:
        caught_code = exc.code

    return {
        "naive_max_loaded_count": len(naive.state.active_vectors),
        "naive_max_missing_flaky": "d_102_flaky" not in naive.state.active_vectors,
        "contiguous_loaded_count": len(contig.state.active_vectors),
        "contiguous_all_present": len(contig.state.active_vectors) == 4,
        "contiguous_blob_fastpath_loads": contig.state.blob_fastpath_loads,
        "contiguous_external_downloads": contig.state.external_downloads,
        "timeout_contract_code": caught_code,
        "isolated_observer_faults": dispatcher.metrics.observer_fault_count,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify contiguous watermark sync and anti-double-fault load shedding."
    )
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    report = run_verification_demo()
    rendered = json.dumps(report, indent=2, sort_keys=True)
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    main()

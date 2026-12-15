"""Content-fingerprinted per-day archive scan cache backed by parallel Rust `scan-archive-day`.

Never writes into `archive_root` (keeps raw archives immutable for Drive manifest verification).
Cache entries live under a separate caller-supplied directory (e.g. `data/research/.day-scan-cache`)
and auto-invalidate whenever any finalized shard in `date=YYYY-MM-DD` is added, removed, resized,
replaced (inode change), modified, or when the Rust engine binary changes.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path
from typing import Any, Dict, Optional

from daytrader.data.backfill import atomic_json

SCAN_CACHE_SCHEMA_VERSION = 4


def _is_finalized_jsonl_name(name: str) -> bool:
    return name.endswith(".jsonl") or name.endswith(".jsonl.gz")


def _archive_scope_id(day_dir: Path) -> str:
    return hashlib.sha256(str(day_dir.resolve()).encode("utf-8")).hexdigest()[:8]


def _scan_has_transient_read_failures(scan: Dict[str, Any]) -> bool:
    failed = scan.get("failed_shards")
    return isinstance(failed, list) and len(failed) > 0


def day_dir_fingerprint(day_dir: Path, *, engine_sha256: str = "") -> Optional[str]:
    """Fast metadata-only SHA-256 fingerprint of finalized JSONL shards in `day_dir`.

    Returns `None` on any transient `OSError` (never collapses to an empty-dir digest).
    """
    entries = []
    try:
        with os.scandir(day_dir) as it:
            for ent in it:
                if not ent.is_file(follow_symlinks=True):
                    continue
                if not _is_finalized_jsonl_name(ent.name):
                    continue
                st = ent.stat(follow_symlinks=True)
                entries.append(
                    (ent.name, st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                )
    except OSError:
        return None
    entries.sort(key=lambda x: x[0])
    h = hashlib.sha256()
    h.update(f"v{SCAN_CACHE_SCHEMA_VERSION}\t{engine_sha256}\n".encode("utf-8"))
    for name, dev, ino, sz, mtime_ns, ctime_ns in entries:
        h.update(f"{name}\t{dev}\t{ino}\t{sz}\t{mtime_ns}\t{ctime_ns}\n".encode("utf-8"))
    return h.hexdigest()


def run_rust_scan_archive_day(
    day_dir: Path,
    asof: str,
    engine_path: Path,
    max_workers: Optional[int] = None,
) -> Dict[str, Any]:
    cmd = [str(engine_path), "scan-archive-day", str(day_dir), asof]
    if max_workers is not None and max_workers > 0:
        cmd.append(str(int(max_workers)))
    proc = subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(proc.stdout)


def _prune_old_day_cache_entries(cache_dir: Path, day: str, scope_id: str, keep_name: str) -> None:
    try:
        for old in cache_dir.glob(f"scan-{day}-{scope_id}-*.json"):
            if old.name != keep_name and old.is_file():
                old.unlink(missing_ok=True)
    except OSError:
        pass


def load_or_scan_archive_day(
    day_dir: Path,
    asof: str,
    engine_path: Path,
    cache_dir: Optional[Path] = None,
    *,
    engine_sha256: str = "",
    precomputed_scan: Optional[Dict[str, Any]] = None,
    precomputed_fingerprint: Optional[str] = None,
    max_workers: Optional[int] = None,
) -> Dict[str, Any]:
    """Return an immutable day scan from `precomputed_scan`, verified cache, or parallel Rust scan.

    Safety invariants:
      - Never reads or writes cache when `day > asof` (prevents empty-asof cache poisoning).
      - Verifies pre-scan and post-scan directory fingerprints match before writing cache
        (prevents TOCTOU caching of a stale scan under a newer directory state).
      - Never caches scans containing `failed_shards` (prevents poisoning cache on transient read errors).
      - Scopes cache keys and pruning by resolved `day_dir` hash so distinct archive roots do not collide.
      - Skips cache cleanly if `day_dir_fingerprint` returns `None` on transient `OSError`.
    """
    day = day_dir.name[5:] if day_dir.name.startswith("date=") else day_dir.name
    cache_eligible = cache_dir is not None and day <= asof
    scope_id = _archive_scope_id(day_dir) if cache_eligible else ""

    if precomputed_scan is not None:
        if (
            cache_eligible
            and cache_dir is not None
            and precomputed_fingerprint is not None
            and not _scan_has_transient_read_failures(precomputed_scan)
        ):
            fp_after = day_dir_fingerprint(day_dir, engine_sha256=engine_sha256)
            if fp_after is not None and fp_after == precomputed_fingerprint:
                cache_dir.mkdir(parents=True, exist_ok=True)
                cache_path = cache_dir / f"scan-{day}-{scope_id}-{fp_after[:16]}.json"
                wrapper = {
                    "schema_version": SCAN_CACHE_SCHEMA_VERSION,
                    "trade_date": day,
                    "engine_sha256": engine_sha256,
                    "fingerprint": fp_after,
                    "scan": precomputed_scan,
                }
                try:
                    atomic_json(cache_path, wrapper)
                    _prune_old_day_cache_entries(cache_dir, day, scope_id, cache_path.name)
                except OSError:
                    pass
        return precomputed_scan

    fp_before = day_dir_fingerprint(day_dir, engine_sha256=engine_sha256) if cache_eligible else None
    if cache_eligible and cache_dir is not None and fp_before is not None:
        cache_path = cache_dir / f"scan-{day}-{scope_id}-{fp_before[:16]}.json"
        if cache_path.is_file():
            try:
                cached = json.loads(cache_path.read_text(encoding="utf-8"))
                if (
                    isinstance(cached, dict)
                    and cached.get("schema_version") == SCAN_CACHE_SCHEMA_VERSION
                    and cached.get("trade_date") == day
                    and cached.get("engine_sha256") == engine_sha256
                    and cached.get("fingerprint") == fp_before
                    and isinstance(cached.get("scan"), dict)
                    and not _scan_has_transient_read_failures(cached["scan"])
                ):
                    return cached["scan"]
            except (OSError, json.JSONDecodeError, ValueError):
                pass

    scan = run_rust_scan_archive_day(day_dir, asof, engine_path, max_workers=max_workers)
    if (
        cache_eligible
        and cache_dir is not None
        and fp_before is not None
        and not _scan_has_transient_read_failures(scan)
    ):
        fp_after = day_dir_fingerprint(day_dir, engine_sha256=engine_sha256)
        if fp_after is not None and fp_after == fp_before:
            cache_dir.mkdir(parents=True, exist_ok=True)
            cache_path = cache_dir / f"scan-{day}-{scope_id}-{fp_after[:16]}.json"
            wrapper = {
                "schema_version": SCAN_CACHE_SCHEMA_VERSION,
                "trade_date": day,
                "engine_sha256": engine_sha256,
                "fingerprint": fp_after,
                "scan": scan,
            }
            try:
                atomic_json(cache_path, wrapper)
                _prune_old_day_cache_entries(cache_dir, day, scope_id, cache_path.name)
            except OSError:
                pass
    return scan

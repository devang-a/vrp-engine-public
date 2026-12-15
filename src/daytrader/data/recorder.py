"""Local MarketRecorder & ArchiveReplayReader (date-partitioned gzip JSONL + SQLite catalog).

Builds an owned, survivorship-free NSE intraday tick, 1m bar, and ATM±10 option-chain
archive starting from Day 1—completely eliminating vendor lock-in and paid expired-F&O fees.
"""
from __future__ import annotations

import gzip
import json
import os
import sqlite3
import time
import zlib
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from daytrader.core.clock import ns_to_ist_date
from daytrader.core.events import (
    BarEvent,
    OptionChainSnapshotEvent,
    OptionStrikeQuote,
    TickEvent,
    serialize_event,
)

_LOCK_RETRY_DELAYS = (0.05, 0.15, 0.3)


def _is_sqlite_lock_error(exc: BaseException) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return any(token in msg for token in ("locked", "busy"))


def _is_valid_snapshot_shard(path: Path) -> bool:
    """Return True if path is an existing, readable, non-empty OptionChainSnapshotEvent shard."""
    if not path.is_file():
        return False
    try:
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped:
                    continue
                obj = json.loads(stripped)
                return (
                    isinstance(obj, dict)
                    and obj.get("event_type") == "OptionChainSnapshotEvent"
                    and isinstance(obj.get("payload"), dict)
                )
    except (OSError, EOFError, zlib.error, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return False


class MarketRecorder:
    """Crash-safe date-partitioned archive writer with SQLite catalog metadata."""

    def __init__(self, archive_root: Path) -> None:
        self.archive_root = archive_root
        self.archive_root.mkdir(parents=True, exist_ok=True)
        self.catalog_path = self.archive_root / "catalog.sqlite"
        self.catalog_degraded = False
        self.quarantined_catalog_path: Optional[Path] = None
        self._init_catalog()

    def _connect_catalog(self) -> sqlite3.Connection:
        con = sqlite3.connect(self.catalog_path, timeout=5.0)
        con.execute("PRAGMA busy_timeout = 5000")
        return con

    def _create_schema(self, con: sqlite3.Connection) -> None:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS archive_files (
                trade_date TEXT NOT NULL,
                stream_kind TEXT NOT NULL,
                file_path TEXT NOT NULL,
                record_count INTEGER NOT NULL DEFAULT 0,
                updated_at_ns INTEGER NOT NULL,
                PRIMARY KEY (trade_date, stream_kind, file_path)
            )
            """
        )

    def _init_catalog(self) -> None:
        for attempt in range(len(_LOCK_RETRY_DELAYS) + 1):
            con: Optional[sqlite3.Connection] = None
            try:
                con = self._connect_catalog()
                row = con.execute("PRAGMA quick_check").fetchone()
                if not row or str(row[0]).lower() != "ok":
                    raise sqlite3.DatabaseError(f"catalog_quick_check_failed:{row}")
                self._create_schema(con)
                con.commit()
                self.catalog_degraded = False
                return
            except sqlite3.DatabaseError as exc:
                if _is_sqlite_lock_error(exc):
                    if attempt < len(_LOCK_RETRY_DELAYS):
                        time.sleep(_LOCK_RETRY_DELAYS[attempt])
                        continue
                    self.catalog_degraded = True
                    return
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass
                    con = None
                self._quarantine_and_rebuild_catalog()
                return
            finally:
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass

    def _quarantine_and_rebuild_catalog(self) -> Optional[Path]:
        ts_ns = time.time_ns()
        quarantined: Optional[Path] = None
        if self.catalog_path.exists():
            quarantined = self.archive_root / f"catalog.sqlite.corrupt.{ts_ns}"
            try:
                self.catalog_path.replace(quarantined)
            except OSError:
                quarantined = None
        for suffix in ("-wal", "-shm", "-journal"):
            sidecar = Path(f"{self.catalog_path}{suffix}")
            if sidecar.exists():
                try:
                    sidecar.replace(self.archive_root / f"catalog.sqlite.corrupt.{ts_ns}{suffix}")
                except OSError:
                    try:
                        sidecar.unlink()
                    except OSError:
                        pass
        self.quarantined_catalog_path = quarantined
        con: Optional[sqlite3.Connection] = None
        try:
            con = self._connect_catalog()
            self._create_schema(con)
            con.commit()
            self.catalog_degraded = False
        except sqlite3.DatabaseError:
            self.catalog_degraded = True
            return quarantined
        finally:
            if con is not None:
                try:
                    con.close()
                except Exception:
                    pass

        for directory in sorted(self.archive_root.glob("date=*")):
            if directory.is_dir():
                try:
                    self.index_native_shards(directory.name[5:], ts_ns, _allow_rebuild=False)
                except Exception:
                    continue
        return quarantined

    def _upsert_catalog_rows(
        self,
        rows: Sequence[Tuple[str, str, str, int, int]],
        *,
        accumulate: bool = False,
        ignore_existing: bool = False,
        _allow_rebuild: bool = True,
    ) -> bool:
        if not rows:
            return True
        if ignore_existing:
            sql = """
                INSERT OR IGNORE INTO archive_files
                    (trade_date, stream_kind, file_path, record_count, updated_at_ns)
                VALUES (?, ?, ?, ?, ?)
            """
        elif accumulate:
            sql = """
                INSERT INTO archive_files (trade_date, stream_kind, file_path, record_count, updated_at_ns)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(trade_date, stream_kind, file_path)
                DO UPDATE SET record_count = record_count + excluded.record_count,
                              updated_at_ns = excluded.updated_at_ns
            """
        else:
            sql = """
                INSERT INTO archive_files (trade_date, stream_kind, file_path, record_count, updated_at_ns)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(trade_date, stream_kind, file_path)
                DO UPDATE SET record_count = excluded.record_count,
                              updated_at_ns = excluded.updated_at_ns
            """

        for attempt in range(len(_LOCK_RETRY_DELAYS) + 1):
            con: Optional[sqlite3.Connection] = None
            try:
                con = self._connect_catalog()
                self._create_schema(con)
                con.executemany(sql, rows)
                con.commit()
                self.catalog_degraded = False
                return True
            except sqlite3.DatabaseError as exc:
                if _is_sqlite_lock_error(exc):
                    if attempt < len(_LOCK_RETRY_DELAYS):
                        time.sleep(_LOCK_RETRY_DELAYS[attempt])
                        continue
                    self.catalog_degraded = True
                    return False
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass
                    con = None
                if _allow_rebuild:
                    self._quarantine_and_rebuild_catalog()
                    return self._upsert_catalog_rows(
                        rows,
                        accumulate=accumulate,
                        ignore_existing=ignore_existing,
                        _allow_rebuild=False,
                    )
                self.catalog_degraded = True
                return False
            finally:
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass
        return False

    def write_events(
        self,
        events: Sequence[Any],
        stream_kind: str,
        trade_date: str,
        ts_now_ns: int,
    ) -> Path:
        day_dir = self.archive_root / f"date={trade_date}"
        day_dir.mkdir(parents=True, exist_ok=True)
        out_path = day_dir / f"{stream_kind}.jsonl.gz"

        serialized_lines = [
            json.dumps(serialize_event(ev), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
            for ev in events
        ]
        with gzip.open(out_path, "at", encoding="utf-8") as fh:
            for line in serialized_lines:
                fh.write(line)

        self._upsert_catalog_rows(
            [(trade_date, stream_kind, str(out_path), len(events), ts_now_ns)],
            accumulate=True,
        )
        return out_path

    def write_instruments_meta(self, instruments: Sequence[Any], trade_date: str) -> Path:
        """Persist canonical instrument metadata (lot_size, freeze_qty, ASM/ESM, ISIN) per day."""
        day_dir = self.archive_root / f"date={trade_date}"
        day_dir.mkdir(parents=True, exist_ok=True)
        out_path = day_dir / "instruments.json"
        existing: Dict[str, Dict[str, Any]] = {}
        if out_path.exists():
            try:
                for row in json.loads(out_path.read_text(encoding="utf-8")):
                    if isinstance(row, dict) and row.get("canonical_id"):
                        existing[str(row["canonical_id"])] = row
            except Exception:
                pass
        for inst in instruments:
            raw_tick = float(inst.tick_size)
            norm_tick = round(raw_tick / 100.0, 4) if raw_tick >= 1.0 else round(max(0.01, raw_tick), 4)
            existing[inst.canonical_id] = {
                "canonical_id": inst.canonical_id,
                "symbol": inst.symbol,
                "segment": inst.segment.value,
                "exchange": inst.exchange.value,
                "tick_size": norm_tick,
                "lot_size": inst.lot_size,
                "freeze_quantity": inst.freeze_quantity,
                "isin": inst.isin,
                "underlying": inst.underlying,
                "expiry": inst.expiry,
                "strike": inst.strike,
                "right": inst.right.value if inst.right else None,
                "is_asm_esm": inst.is_asm_esm,
                "upstox_key": inst.upstox_key,
                "zerodha_symbol": inst.zerodha_symbol,
            }
        ordered = [existing[k] for k in sorted(existing.keys())]
        payload = json.dumps(ordered, indent=2, sort_keys=True, allow_nan=False)
        tmp = day_dir / f"instruments.{os.getpid()}.{time.time_ns()}.json.tmp"
        try:
            tmp.write_text(payload, encoding="utf-8")
            tmp.replace(out_path)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
        return out_path

    def write_snapshot_shard(self, event: OptionChainSnapshotEvent) -> Path:
        """One atomic snapshot per minute per underlying; preserves the first valid observation."""
        day = ns_to_ist_date(event.ts_event_ns)
        directory = self.archive_root / f"date={day}"
        directory.mkdir(parents=True, exist_ok=True)
        minute = event.ts_event_ns // 60_000_000_000
        raw_und = "".join(
            ch for ch in str(event.underlying or "NIFTY").strip().lower() if ch.isalnum() or ch == "_"
        )
        stream_kind = "nifty_option_chain" if (not raw_und or raw_und == "nifty") else f"{raw_und}_option_chain"
        path = directory / f"{stream_kind}-{minute}.jsonl.gz"

        # Validate JSON serialization strictly (rejects NaN/Infinity) before touching disk.
        line = json.dumps(serialize_event(event), sort_keys=True, allow_nan=False) + "\n"

        # Preserve first valid observation for a minute slot instead of clobbering on slow/late retry.
        if _is_valid_snapshot_shard(path):
            self._upsert_catalog_rows(
                [(day, stream_kind, str(path), 1, event.ts_event_ns)],
                ignore_existing=True,
            )
            return path

        tmp = directory / f"{path.name}.{os.getpid()}.{time.time_ns()}.tmp"
        try:
            with tmp.open("wb") as raw:
                with gzip.open(raw, "wt", encoding="utf-8") as fh:
                    fh.write(line)
                raw.flush()
                os.fsync(raw.fileno())
            tmp.replace(path)
        except Exception:
            tmp.unlink(missing_ok=True)
            raise
        self._catalog_shard(path, day, stream_kind, 1, event.ts_event_ns)
        return path

    def _catalog_shard(self, path: Path, day: str, kind: str, count: int, now_ns: int) -> None:
        self._upsert_catalog_rows([(day, kind, str(path), count, now_ns)])

    def _known_files_for_date(self, trade_date: str, *, _allow_rebuild: bool = True) -> Optional[set[str]]:
        for attempt in range(len(_LOCK_RETRY_DELAYS) + 1):
            con: Optional[sqlite3.Connection] = None
            try:
                con = self._connect_catalog()
                self._create_schema(con)
                known = {
                    row[0]
                    for row in con.execute(
                        "SELECT file_path FROM archive_files WHERE trade_date=?",
                        (trade_date,),
                    ).fetchall()
                }
                self.catalog_degraded = False
                return known
            except sqlite3.DatabaseError as exc:
                if _is_sqlite_lock_error(exc):
                    if attempt < len(_LOCK_RETRY_DELAYS):
                        time.sleep(_LOCK_RETRY_DELAYS[attempt])
                        continue
                    self.catalog_degraded = True
                    return None
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass
                    con = None
                if _allow_rebuild:
                    self._quarantine_and_rebuild_catalog()
                    return self._known_files_for_date(trade_date, _allow_rebuild=False)
                self.catalog_degraded = True
                return None
            finally:
                if con is not None:
                    try:
                        con.close()
                    except Exception:
                        pass
        return None

    def index_native_shards(self, trade_date: str, now_ns: int, *, _allow_rebuild: bool = True) -> int:
        """Recover finalized native shards absent from catalog after a crash/restart.

        Raw protobuf frames live one directory below replay events, preserving all
        five depth levels and vendor fields without feeding duplicate replay ticks.
        """
        directory = self.archive_root / f"date={trade_date}"
        if not directory.is_dir():
            return 0
        known = self._known_files_for_date(trade_date, _allow_rebuild=_allow_rebuild)
        if known is None:
            return 0

        pending_rows: List[Tuple[str, str, str, int, int]] = []
        for pattern, kind in (
            ("ws_ticks-*.jsonl.gz", "ws_ticks"),
            ("raw/upstox_v3-*.jsonl.gz", "upstox_v3_raw"),
            ("nifty_option_chain-*.jsonl.gz", "nifty_option_chain"),
            ("sensex_option_chain-*.jsonl.gz", "sensex_option_chain"),
            ("bars_1m.jsonl.gz", "bars_1m"),
            ("equity_ticks.jsonl.gz", "equity_ticks"),
            ("nifty_option_ticks.jsonl.gz", "nifty_option_ticks"),
            ("nifty_option_chain.jsonl.gz", "nifty_option_chain"),
            ("sensex_option_chain.jsonl.gz", "sensex_option_chain"),
        ):
            for path in sorted(directory.glob(pattern)):
                if str(path) in known:
                    continue
                try:
                    with gzip.open(path, "rt", encoding="utf-8") as fh:
                        count = sum(1 for line in fh if line.strip())
                except (OSError, EOFError, zlib.error, UnicodeDecodeError):
                    # Isolate one corrupt/truncated shard so startup & future recording never abort.
                    continue
                pending_rows.append((trade_date, kind, str(path), count, now_ns))
                known.add(str(path))

        if not pending_rows:
            return 0
        if not self._upsert_catalog_rows(pending_rows, _allow_rebuild=_allow_rebuild):
            return 0
        return len(pending_rows)

    def write_bars(self, bars: Sequence[BarEvent], ts_now_ns: int) -> Dict[str, int]:
        """Idempotently merge & deduplicate 1m bars per trading day."""
        by_day: Dict[str, List[BarEvent]] = {}
        for bar in bars:
            d = ns_to_ist_date(bar.ts_open_ns)
            by_day.setdefault(d, []).append(bar)
        counts: Dict[str, int] = {}
        catalog_rows: List[Tuple[str, str, str, int, int]] = []
        for d, day_bars in sorted(by_day.items()):
            day_dir = self.archive_root / f"date={d}"
            day_dir.mkdir(parents=True, exist_ok=True)
            out_path = day_dir / "bars_1m.jsonl.gz"

            merged: Dict[tuple, BarEvent] = {}
            if out_path.exists():
                for prev in load_archived_events(out_path):
                    if isinstance(prev, BarEvent):
                        merged[(prev.instrument_id, prev.interval_sec, prev.ts_open_ns)] = prev
            for b in day_bars:
                merged[(b.instrument_id, b.interval_sec, b.ts_open_ns)] = b

            ordered = sorted(merged.values(), key=lambda x: (x.ts_open_ns, x.instrument_id))
            serialized = [
                json.dumps(serialize_event(ev), sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
                for ev in ordered
            ]
            tmp_path = day_dir / f"bars_1m.{os.getpid()}.{time.time_ns()}.jsonl.gz.tmp"
            try:
                with gzip.open(tmp_path, "wt", encoding="utf-8") as fh:
                    for line in serialized:
                        fh.write(line)
                tmp_path.replace(out_path)
            except Exception:
                tmp_path.unlink(missing_ok=True)
                raise

            catalog_rows.append((d, "bars_1m", str(out_path), len(ordered), ts_now_ns))
            counts[d] = len(ordered)
        if catalog_rows:
            self._upsert_catalog_rows(catalog_rows)
        return counts


def load_archived_events(path: Path) -> List[Any]:
    """Hydrate archived TickEvent / BarEvent / OptionChainSnapshotEvent records for replay."""
    events: List[Any] = []
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            obj = json.loads(line)
            etype = obj["event_type"]
            p = obj["payload"]
            if etype == "BarEvent":
                events.append(BarEvent(**p))
            elif etype == "TickEvent":
                events.append(TickEvent(**p))
            elif etype == "OptionChainSnapshotEvent":
                strikes = tuple(OptionStrikeQuote(**s) for s in p["strikes"])
                events.append(
                    OptionChainSnapshotEvent(
                        ts_event_ns=p["ts_event_ns"],
                        underlying=p["underlying"],
                        expiry=p["expiry"],
                        spot_price=p["spot_price"],
                        strikes=strikes,
                    )
                )
    return events

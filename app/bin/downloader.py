import contextlib
import dataclasses
import enum
import io
import json
import os.path
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from collections.abc import Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, LiteralString, NamedTuple, cast

import jinja2
import psycopg
from psycopg.rows import dict_row
from rich.console import Console
from sslog import logger

from app.bt_client import (
    ETA_INF,
    BTClient,
    NeptuneClient,
    Torrent,
    TorrentFile,
    TorrentNotFoundError,
    TorrentState,
)
from app.config import DownloaderConfig
from app.const import (
    BT_TAG_DOWNLOADING,
    BT_TAG_FILE_SELECTED,
    BT_TAG_PROCESS_ERROR,
    BT_TAG_PROCESSING,
    BT_TAG_SELECTING_FILES,
    EXCLUDED_CATEGORY,
    TZ_SHANGHAI,
    ItemStatus,
    pick_order_clause,
)
from app.db import Connection, Database
from app.hardcode_subtitle import check_hardcode_chinese_subtitle
from app.mediainfo import extract_bdinfo_from_dir, extract_mediainfo_from_file
from app.mt import MTeamDomain
from app.rpc import (
    RPC_DELETE_TORRENT,
    RPC_PING,
    DeleteTorrentPayload,
    PingPayload,
    process_commands,
)
from app.torrent import (
    File,
    bdmv_disc_path,
)
from app.torrent_store import TorrentStore
from app.utils import human_readable_size, must_find_executable, set_torrent_comment

_TRACKER_DEAD_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"Inactive for over \d+ days"), "inactive"),
    (re.compile(r"torrent not registered with this tracker", re.IGNORECASE), "not_registered"),
)


def format_exc(e: Exception) -> str:
    f = io.StringIO()
    with f:
        f.write(f"{e}\n")
        Console(legacy_windows=True, width=1000, file=f, no_color=True).print_exception()
        return f.getvalue()


class Status(enum.IntEnum):
    unknown = 0
    downloading = 1
    done = 3


@dataclasses.dataclass(frozen=True, slots=True)
class PickContext:
    picked: int = 0
    has_pending: bool = False
    no_space: bool = False


@dataclasses.dataclass(frozen=True, slots=True)
class LoopContext:
    min_eta: float = 300
    had_work: bool = False


class JobMeta(NamedTuple):
    tid: int
    is_bdmv: bool
    selected_index: list[int]


def _init_local_sqlite(data_dir: Path) -> Path:
    """Create and initialize the local SQLite torrent cache. Returns the db path."""
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "state.db"
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        _run_local_sqlite_migrations(conn)
    return db_path


_LOCAL_SQLITE_MIGRATIONS_DIR = (
    Path(__file__).resolve().parent.parent / "sql" / "local_sqlite_migrations"
)


def _run_local_sqlite_migrations(db: sqlite3.Connection) -> None:
    """Run SQLite cache migrations, tracking applied versions in `schema_version` table."""
    if not _LOCAL_SQLITE_MIGRATIONS_DIR.exists():
        return
    db.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)")
    current = db.execute("SELECT MAX(version) FROM schema_version").fetchone()[0] or 0
    for f in sorted(_LOCAL_SQLITE_MIGRATIONS_DIR.iterdir()):
        if not (f.is_file() and f.suffix == ".sql"):
            continue
        version = int(f.stem.split("_")[0])
        if version <= current:
            continue
        db.executescript(f.read_text(encoding="utf-8"))
        db.execute("INSERT INTO schema_version (version) VALUES (?)", (version,))
        db.commit()


def _pick_where(config: DownloaderConfig) -> LiteralString:
    # Inline the pending_download_threads view predicates instead of selecting from
    # the view, because FOR UPDATE cannot be used on views.
    seeder_clause: LiteralString = cast(LiteralString, config.seeder_condition)

    return f"""
        thread.deleted = false
        and thread.seeders != 0
        and thread.mediainfo = ''
        and thread.api_mediainfo = ''
        and thread.info_hash != ''
        and thread.selected_size > 0
        and thread.selected_size < $1
        and not (thread.category = any ($2))
        and thread.selected_index is not null
        and array_length(thread.selected_index, 1) > 0
        and ({seeder_clause})
        and not exists (select 1 from job where job.tid = thread.tid)
    """


def _pick_query(config: DownloaderConfig) -> LiteralString:
    # The query locks candidate rows on the thread table directly so that
    # concurrent downloaders pick disjoint sets without a global advisory lock —
    # PostgreSQL's row-level SKIP LOCKED handles the coordination natively.
    # Columns are listed explicitly to avoid transferring the large
    # mediainfo/api_mediainfo text columns over the wire.
    order_clause = pick_order_clause(config.pick_strategy)

    return f"""
    select
        thread.tid, thread.size, thread.info_hash, thread.seeders,
        thread.category, thread.deleted, thread.created_at, thread.upload_at,
        thread.api_mediainfo_at, thread.torrent_fetched_at, thread.selected_size,
        thread.torrent_invalid, thread.generated_mediainfo_at, thread.exported_at,
        thread.selected_index, thread.type
    from thread
    where {_pick_where(config)}
    {order_clause}
    limit $3
    for update of thread skip locked
    """


def _has_pending_query(config: DownloaderConfig) -> LiteralString:
    """Existence check sharing the pick predicate, without ordering or row locks."""
    return f"""
    select 1 from thread
    where {_pick_where(config)}
    limit 1
    """


@dataclasses.dataclass(kw_only=True, frozen=True)
class Downloader:
    db: Database
    config: DownloaderConfig
    client: BTClient
    store: TorrentStore
    _torrent_cache_db_path: Path
    mediainfo_bin: str = dataclasses.field(
        default_factory=lambda: must_find_executable("mediainfo")
    )
    ffprobe_bin: str = dataclasses.field(default_factory=lambda: must_find_executable("ffprobe"))
    ffmpeg_bin: str = dataclasses.field(default_factory=lambda: must_find_executable("ffmpeg"))
    bdinfo_bin: str = dataclasses.field(default_factory=lambda: must_find_executable("BDInfo"))
    thread_filter_template: jinja2.Template | None = None
    _mediainfo_cache: dict[str, tuple[str, bool]] = dataclasses.field(default_factory=dict)

    @classmethod
    def new(cls, cfg: DownloaderConfig) -> Downloader:
        logger.info("initializing downloader {}, node_id={}", cfg.version, cfg.node_id)
        logger.info("connecting to database...")
        db = Database(cfg.pg_dsn())
        logger.info("database pool created")
        if not cfg.neptune_base_url or not cfg.neptune_token:
            raise ValueError("no download client configured: set NEPTUNE_URL and NEPTUNE_TOKEN")
        client: BTClient = NeptuneClient(
            base_url=cfg.neptune_base_url,
            token=cfg.neptune_token,
        )

        logger.info("download client created, type={}", type(client).__name__)

        thread_filter_template: jinja2.Template | None = None
        if cfg.thread_filter:
            thread_filter_template = jinja2.Environment().from_string(cfg.thread_filter)

        store = TorrentStore(cfg)
        logger.info("torrent store created")

        cache_db_path = _init_local_sqlite(cfg.data_dir)
        logger.info("local torrent cache initialized")

        return Downloader(
            config=cfg,
            db=db,
            client=client,
            store=store,
            thread_filter_template=thread_filter_template,
            _torrent_cache_db_path=cache_db_path,
        )

    def __post_init__(self) -> None:
        logger.info("testing database connection...")
        try:
            self.db.fetch_val("select version()")
        except Exception:
            logger.exception("failed to connect to database")
            sys.exit(1)

        logger.info("successfully connect to database")

        logger.info("waiting for database migrations...")
        self.db.wait_db_migration()

        logger.info("connecting to download client...")
        version = self.client.app_version()
        logger.info("successfully connect to download client {}", version)

        logger.info("using mediainfo at {}", self.mediainfo_bin)
        logger.info("using ffprobe at {}", self.ffprobe_bin)
        logger.info("using ffmpeg at {}", self.ffmpeg_bin)
        logger.info("using bdinfo at {}", self.bdinfo_bin)

    def _torrent_cache_get(self, tid: int) -> bytes | None:
        with sqlite3.connect(str(self._torrent_cache_db_path)) as conn:
            row = conn.execute("SELECT content FROM torrent_cache WHERE tid = ?", (tid,)).fetchone()
            if row:
                return row[0]
        return None

    def _torrent_cache_put(self, tid: int, content: bytes) -> None:
        with sqlite3.connect(str(self._torrent_cache_db_path)) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO torrent_cache (tid, content) VALUES (?, ?)",
                (tid, content),
            )
            conn.commit()

    def _get_torrent_content(self, tid: int) -> bytes | None:
        """Get torrent content, checking local SQLite cache first then falling back to S3."""
        cached = self._torrent_cache_get(tid)
        if cached is not None:
            logger.debug("torrent cache hit for tid={}", tid)
            return cached
        content = self.store.read(tid)
        if content is not None:
            self._torrent_cache_put(tid, content)
            logger.debug("torrent cache populated for tid={}", tid)
        return content

    def start(self) -> None:
        logger.info("downloader started, entering main loop")
        interval = 1
        while True:
            self.__heart_beat()
            self.__wait_for_notify(interval)
            interval = 60 * 5
            try:
                self.__process_commands()
            except Exception:
                logger.exception("failed to process commands")

            had_work = True
            loop_ctx = LoopContext()
            while had_work:
                self.client.tick()
                try:
                    loop_ctx = self.__run_at_interval()
                except Exception:
                    logger.exception("failed to run")
                    loop_ctx = LoopContext()
                had_work = loop_ctx.had_work
                try:
                    if self.__process_commands():
                        had_work = True
                except Exception:
                    logger.exception("failed to process commands")

            interval = min(300, abs(int(loop_ctx.min_eta)) + 5)

            self._report_status(
                f"sleep until {(datetime.now(tz=TZ_SHANGHAI) + timedelta(seconds=interval)):%H:%M:%S}"
            )
            logger.info("loop done, sleeping for {}s", interval)

    def __wait_for_notify(self, timeout: float) -> None:
        """Wait for a PG notification or until timeout expires."""
        try:
            channel = f"node_rpc_{self.config.node_id}"
            with psycopg.connect(self.config.pg_dsn(), autocommit=True) as conn:
                conn.execute(f'LISTEN "{channel}"')  # type: ignore
                for _ in conn.notifies(timeout=timeout, stop_after=1):
                    pass
        except Exception:
            time.sleep(timeout)

    def __process_commands(self) -> bool:
        """Poll and execute pending RPC commands for this downloader."""
        return process_commands(
            self.db,
            self.config.node_id,
            {
                RPC_DELETE_TORRENT: self.__handle_cmd_delete_torrent,
                RPC_PING: self.__handle_cmd_ping,
            },
        )

    @staticmethod
    def __handle_cmd_ping(_payload: PingPayload) -> dict[str, str]:
        return {"pong": "ok"}

    def _delete_torrent_files(self, info_hash: str) -> None:
        save_path = Path(self.config.download_path) / info_hash.lower()
        shutil.rmtree(save_path, ignore_errors=True)

    @staticmethod
    def _is_ssd(path: str) -> bool:
        """Check if the filesystem at `path` is backed by an SSD via lsblk ROTA."""
        try:
            result = subprocess.run(
                ["lsblk", "-ndo", "ROTA", path],
                capture_output=True,
                text=True,
                timeout=5,
            )
            return result.returncode == 0 and result.stdout.strip() == "0"
        except Exception:
            logger.warning("Cannot determine storage type of %s, assume not SSD", path)
            return False

    def __trim_fs(self) -> None:
        """Run fstrim on the download volume to reclaim freed blocks.

        Requires CAP_SYS_ADMIN on the container and download_path
        to be a real mount point (bind mount or named volume).
        Only runs when the backing storage is an SSD.
        """
        if not self._is_ssd(self.config.download_path):
            logger.info("download volume is not SSD, skip fstrim")
            return

        try:
            result = subprocess.run(
                ["fstrim", "-v", self.config.download_path],
                capture_output=True,
                timeout=600,
                text=True,
            )
            if result.returncode == 0:
                # fstrim output example: "/data: 10.5 GiB (11274289152 bytes) trimmed"
                trimmed = result.stdout.strip() or result.stderr.strip()
                logger.info("fstrim complete: {}", trimmed)
            else:
                logger.warning(
                    "fstrim failed (code {}): {}", result.returncode, result.stderr.strip()
                )
        except FileNotFoundError:
            logger.warning("fstrim binary not found, skip trimming")
        except subprocess.TimeoutExpired:
            logger.warning("fstrim timed out after 600s")
        except Exception:
            logger.exception("fstrim error")

    def __handle_cmd_delete_torrent(self, payload: DeleteTorrentPayload) -> dict[str, str]:
        self.client.torrents_delete(torrent_hashes=payload.info_hash, delete_files=True)
        self._delete_torrent_files(payload.info_hash)
        self.__update_job_status(
            status=ItemStatus.REMOVED_FROM_DOWNLOAD_CLIENT,
            info_hash=payload.info_hash,
            removed_reason="rpc",
        )
        return {"info_hash": payload.info_hash}

    def __cleanup_orphan_files(self, torrents: Sequence[Torrent]) -> int:
        """Delete download directories that have no corresponding active job.

        Scans download_path for info_hash directories and removes any that
        don't have an active job in the database.

        Returns the number of removed directories.
        """
        download_path = Path(self.config.download_path)
        if not download_path.is_dir():
            return 0

        logger.info("starting orphan file cleanup")

        # Get all info_hashes with active jobs (any status except terminal ones)
        active_hashes: set[str] = {
            row[0]
            for row in self.db.fetch_all(
                """
                select distinct info_hash from job
                where status not in ('done', 'failed', 'removed_from_download_client', 'skipped')
                """
            )
        }

        # Also include hashes with completed jobs (files might still be needed briefly)
        # and hashes currently in the download client
        client_hashes = {t.hash for t in torrents}

        protected_hashes = active_hashes | client_hashes

        removed_count = 0
        removed_size = 0

        for entry in download_path.iterdir():
            if not entry.is_dir():
                continue

            info_hash = entry.name.lower()
            if info_hash in protected_hashes:
                continue

            try:
                dir_size = sum(f.stat().st_size for f in entry.rglob("*") if f.is_file())
                shutil.rmtree(entry)
                removed_count += 1
                removed_size += dir_size
                logger.info(
                    "removed orphan directory {} ({})", entry.name, human_readable_size(dir_size)
                )
            except Exception:
                logger.exception("failed to remove orphan directory {}", entry.name)

        if removed_count > 0:
            logger.info(
                "orphan cleanup done: removed {} directories, freed {}",
                removed_count,
                human_readable_size(removed_size),
            )
        else:
            logger.info("orphan cleanup done: no orphan files found")

        return removed_count

    def __run_at_interval(self) -> LoopContext:
        self._report_status("torrents")
        t0 = time.monotonic()
        torrents = self.client.torrents_info()
        logger.info("torrents_info: {} torrents in {:.1f}s", len(torrents), time.monotonic() - t0)
        completed, min_eta = self.__process_torrents(torrents)
        self._report_status("picking")
        ctx = self.__pick_and_add_jobs()
        if not completed and ctx.picked == 0 and ctx.no_space and ctx.has_pending:
            self.__maybe_evict_slowest()
        try:
            removed_count = self.__cleanup_orphan_files(torrents)
        except Exception:
            logger.exception("orphan cleanup failed")
            removed_count = 0
        if completed or removed_count > 0:
            self.__trim_fs()
        return LoopContext(min_eta=min_eta, had_work=completed or ctx.picked > 0)

    def _report_status(self, status: str) -> None:
        """Update node status directly in DB for hang-debugging visibility."""
        if self.config.disable_status_report:
            return
        with contextlib.suppress(Exception):
            self.db.execute(
                "update node set status = $1, last_seen = now() where id = $2",
                [status, self.config.node_id],
            )

    def __heart_beat(self) -> None:
        if self.config.disable_debug_info:
            debug_info = ""
        else:
            debug_info = self.client.global_debug_info()

        self.db.execute(
            """
            insert into node (id, last_seen, version, debug_info) values ($1, $2, $3, $4)
            on conflict (id) do update set last_seen = excluded.last_seen, version = excluded.version, debug_info = excluded.debug_info
            """,
            [
                self.config.node_id,
                datetime.now(tz=TZ_SHANGHAI),
                self.config.version,
                debug_info,
            ],
        )

    def __set_tags(self, info_hash: str, *, remove: str, add: str) -> None:
        """Swap informational tags on a torrent."""
        self.client.torrents_remove_tags(tags=[remove], torrent_hashes=info_hash)
        self.client.torrents_add_tags(tags=[add], torrent_hashes=info_hash)

    @staticmethod
    def __update_job_on_conn(
        conn: Connection,
        node_id: str,
        *,
        status: str,
        info_hash: str = "",
        tid: int = 0,
        failed_reason: str = "",
        removed_reason: str = "",
    ) -> None:
        if info_hash:
            conn.execute(
                """update job set status = $1, failed_reason = $2, removed_reason = $3, updated_at = current_timestamp,
                   completed_at = case when $1 = 'done' then current_timestamp else completed_at end
                   where info_hash = $4 and node_id = $5""",
                [status, failed_reason, removed_reason, info_hash, node_id],
            )
        else:
            conn.execute(
                """update job set status = $1, failed_reason = $2, removed_reason = $3, updated_at = current_timestamp,
                   completed_at = case when $1 = 'done' then current_timestamp else completed_at end
                   where tid = $4 and node_id = $5""",
                [status, failed_reason, removed_reason, tid, node_id],
            )

    def __update_job_status(
        self,
        *,
        status: str,
        info_hash: str = "",
        tid: int = 0,
        failed_reason: str = "",
        removed_reason: str = "",
    ) -> None:
        """Update job status. Identify job by info_hash or tid (plus node_id)."""
        with self.db.connection() as conn, conn.transaction():
            self.__update_job_on_conn(
                conn,
                self.config.node_id,
                status=status,
                info_hash=info_hash,
                tid=tid,
                failed_reason=failed_reason,
                removed_reason=removed_reason,
            )

    def __process_torrents(self, torrents: Sequence[Torrent]) -> tuple[bool, float]:
        """Process all torrents in the download client in a single pass.

        Returns (completed, min_eta) where min_eta is the smallest ETA
        among downloading torrents (seconds), or 300 if none.
        """
        t0 = time.monotonic()
        logger.info("__process_torrents")
        now = datetime.now(tz=TZ_SHANGHAI)
        completed = False
        if not torrents:
            logger.info("client has no torrents")
            return False, 300
        min_eta = 300.0
        # Mark jobs as removed-from-client if their torrent is no longer in client
        torrent_hashes = [x.hash for x in torrents]
        self.db.execute(
            """
                update job set
                  status = $1,
                  removed_reason = $6,
                  updated_at = $5
                where (not info_hash = any($2)) and node_id = $3 and status = $4
                """,
            [
                ItemStatus.REMOVED_FROM_DOWNLOAD_CLIENT,
                torrent_hashes,
                self.config.node_id,
                ItemStatus.DOWNLOADING,
                now,
                "manual",
            ],
        )
        # Fetch all downloading jobs for this node
        job_rows = self.db.fetch_all(
            """
            select job.info_hash,
                   thread.type,
                   thread.tid,
                   thread.selected_index
            from job
            join thread on (thread.tid = job.tid)
            where job.node_id = $1 and job.status = $2
            """,
            [self.config.node_id, ItemStatus.DOWNLOADING],
        )
        managed_hashes: set[str] = {r[0] for r in job_rows}
        hash_to_meta: dict[str, JobMeta] = {
            r[0].lower(): JobMeta(
                tid=r[2],
                is_bdmv=r[1] == "bdmv",
                selected_index=r[3],
            )
            for r in job_rows
        }

        # Stalled detection via job.last_progress_at: no progress for N+ days
        stalled_hashes: set[str] = set()
        if managed_hashes:
            stale_cutoff = now - timedelta(days=self.config.stalled_days)
            near_complete_cutoff = now - timedelta(hours=self.config.stalled_near_complete_hours)
            stalled_rows = self.db.fetch_all(
                "select info_hash from job where node_id = $1 and status = $2 "
                "and (last_progress_at < $3 or (last_progress_at is null and start_download_time < $3) "
                "or (progress > 0.8 and (last_progress_at < $4 or (last_progress_at is null and start_download_time < $4))))",
                [self.config.node_id, ItemStatus.DOWNLOADING, stale_cutoff, near_complete_cutoff],
            )
            stalled_hashes = {r[0] for r in stalled_rows}
        t2 = time.monotonic()
        logger.info(
            "db queries done in {:.1f}s, managed={} stalled={}",
            t2 - t0,
            len(managed_hashes),
            len(stalled_hashes),
        )

        counts: dict[str, int] = {}
        downloading_torrents: list[Torrent] = []
        uploading_torrents: list[Torrent] = []

        # ---- Phase 1: collect downloading/uploading, handle other states ----
        for t in torrents:
            # Torrent not in managed (downloading) jobs — check if it has a job at all
            if t.hash not in managed_hashes:
                self.__handle_unmanaged_torrent(t)
                counts["unmanaged"] = counts.get("unmanaged", 0) + 1
                continue

            # Cleanup stalled torrents (no download size recorded for 3+ days)
            if t.hash in stalled_hashes:
                logger.info("cleanup stalled torrent {}", t.name)
                self.__update_job_status(
                    status=ItemStatus.REMOVED_FROM_DOWNLOAD_CLIENT,
                    info_hash=t.hash,
                    removed_reason="stalled",
                )
                self.db.execute(
                    "update thread set torrent_invalid = 'stalled' where info_hash = $1",
                    [t.hash],
                )
                self.client.torrents_delete(torrent_hashes=t.hash, delete_files=True)
                self._delete_torrent_files(t.hash)
                counts["stalled"] = counts.get("stalled", 0) + 1
                continue

            # Tracker rejected the torrent (.torrent is dead); remove it directly
            dead_reason = next(
                (
                    reason
                    for pattern, reason in _TRACKER_DEAD_PATTERNS
                    if any(pattern.search(msg) for msg in t.tracker_errors.values())
                ),
                None,
            )
            if dead_reason is not None:
                logger.info("cleanup {} torrent {}", dead_reason, t.name)
                self.__update_job_status(
                    status=ItemStatus.REMOVED_FROM_DOWNLOAD_CLIENT,
                    info_hash=t.hash,
                    removed_reason=dead_reason,
                )
                self.db.execute(
                    "update thread set torrent_invalid = $1 where info_hash = $2",
                    [dead_reason, t.hash],
                )
                self.client.torrents_delete(torrent_hashes=t.hash, delete_files=True)
                self._delete_torrent_files(t.hash)
                counts[dead_reason] = counts.get(dead_reason, 0) + 1
                continue

            # Torrent in error state → mark failed and delete
            if t.state == TorrentState.ERRORED:
                logger.info("torrent {} in error state", t.name)
                self.__update_job_status(
                    status=ItemStatus.FAILED,
                    info_hash=t.hash,
                    failed_reason=t.error_message or "torrent error",
                )
                self._delete_torrent_with_retry(t.hash)
                counts["errored"] = counts.get("errored", 0) + 1
                continue

            # Skip torrents that failed processing
            if BT_TAG_PROCESS_ERROR in t.tags:
                counts["process_error"] = counts.get("process_error", 0) + 1
                continue

            # File not yet selected → select files, clear limit
            if BT_TAG_FILE_SELECTED not in t.tags:
                meta = hash_to_meta[t.hash.lower()]
                self.__fix_file_selection(
                    t,
                    meta.selected_index,
                    meta.is_bdmv,
                )
                self.client.torrents_set_download_limit(limit=0, torrent_hashes=t.hash)
                self.client.torrents_add_tags(tags=[BT_TAG_FILE_SELECTED], torrent_hashes=t.hash)
                if t.state == TorrentState.PAUSED:
                    self.client.torrents_resume(torrent_hashes=t.hash)
                counts["need_select"] = counts.get("need_select", 0) + 1
                continue

            # Defer uploading torrents to phase 3 (individual mediainfo processing)
            if t.state == TorrentState.UPLOADING:
                uploading_torrents.append(t)
                continue

            # Paused → resume (don't do this for uploading; already deferred above)
            if t.state == TorrentState.PAUSED:
                logger.info("resuming stopped torrent {} (tags={})", t.name, t.tags)
                self.__set_tags(t.hash, remove=BT_TAG_SELECTING_FILES, add=BT_TAG_DOWNLOADING)
                self.client.torrents_resume(torrent_hashes=t.hash)
                counts["paused"] = counts.get("paused", 0) + 1
                continue

            # Downloading — accumulate for batch update
            counts["downloading"] = counts.get("downloading", 0) + 1
            downloading_torrents.append(t)

        # ---- Phase 2: batch-update all downloading progress via pipeline ----
        if downloading_torrents:
            min_eta = self.__batch_update_downloading(downloading_torrents, now)

        # ---- Phase 3: process at most one completed torrent (mediainfo extraction) ----
        # Limit to one per call so that __pick_and_add_jobs() runs between
        # mediainfo extractions, keeping the download pipeline responsive.
        if uploading_torrents:
            t = uploading_torrents[0]
            completed = True
            self.__set_tags(t.hash, remove=BT_TAG_DOWNLOADING, add=BT_TAG_PROCESSING)
            meta = hash_to_meta[t.hash.lower()]
            self._report_status(f"mediainfo:{meta.tid}:{t.name[:20]}")
            self.__process_completed_torrent(t, meta)
            counts["uploading"] = counts.get("uploading", 0) + 1

        t3 = time.monotonic()
        logger.info(
            "process_torrents done in {:.1f}s (loop={:.1f}s) counts={} min_eta={:.0f}s",
            t3 - t0,
            t3 - t2,
            counts,
            min_eta,
        )
        return completed, min_eta

    def __job_debug_info(self, torrent: Torrent) -> str:
        if self.config.disable_debug_info:
            if not torrent.tracker_errors:
                return ""
            return json.dumps(torrent.tracker_errors, indent=2, ensure_ascii=False)

        try:
            debug: object = json.loads(self.client.torrent_debug_info(torrent.hash))
        except json.JSONDecodeError as e:
            debug = repr(e)
        if not isinstance(debug, dict):
            debug = {"debug": debug}
        debug.update(torrent.tracker_errors)
        return json.dumps(debug, indent=2, ensure_ascii=False)

    def __batch_update_downloading(self, torrents: list[Torrent], now: datetime) -> float:
        """Batch update job progress and track download progress locally.

        Uses psycopg3 pipeline mode to send all N SQL statements in a single
        connection + sync round-trip.

        Returns min_eta (smallest computed ETA in seconds), or 300 if none.
        """
        node_id = self.config.node_id
        status = ItemStatus.DOWNLOADING
        min_eta = 300.0

        # Compare against current job progress to detect changes
        prev_progress: dict[str, float] = {}
        if torrents:
            hashes = [t.hash for t in torrents]
            rows = self.db.fetch_all(
                "select info_hash, progress from job where info_hash = any($1) and node_id = $2 and status = $3",
                [hashes, node_id, status],
            )
            prev_progress = {r[0]: r[1] for r in rows}

        # Fetched before opening the connection: each call is a HTTP request
        # and must not hold a pooled connection while the pipeline is idle.
        debug_by_hash: dict[str, str] = {t.hash: self.__job_debug_info(t) for t in torrents}

        with self.db.connection() as conn, conn.pipeline():
            for t in torrents:
                new_progress = round(t.completed / t.size, 4) if t.size > 0 else 0.0
                progress_changed = new_progress != prev_progress.get(t.hash, -1.0)
                dlspeed = t.dlspeed
                # Compute ETA from download speed
                if dlspeed and dlspeed > 0:
                    eta = int(max(0, t.size - t.completed) / dlspeed)
                else:
                    eta = ETA_INF
                min_eta = min(min_eta, eta)
                debug = debug_by_hash.get(t.hash, "")
                conn.execute(
                    "update job set progress=$1, dlspeed=$2, eta=$3,"
                    " error_message=$4, updated_at=$5, debug_info=$9"
                    + (", last_progress_at=$10" if progress_changed else "")
                    + " where info_hash=$6 and node_id=$7 and status=$8",
                    [
                        round(t.completed / t.size, 4) if t.size > 0 else 0.0,
                        dlspeed,
                        eta,
                        t.error_message,
                        now,
                        t.hash,
                        node_id,
                        status,
                        debug,
                    ]
                    + ([now] if progress_changed else []),
                )
        return min_eta

    def __handle_unmanaged_torrent(self, t: Torrent) -> None:
        """Handle a torrent in the download client that has no active downloading job.

        Try to reclaim if a job exists with removed-by-client status
        (e.g. was prematurely marked due to async add), otherwise delete it.
        """
        with self.db.connection() as conn, conn.transaction():
            restored = conn.fetch_val(
                """
                update job set status = $1, failed_reason = '', updated_at = current_timestamp
                where info_hash = $2 and node_id = $3 and status = $4
                returning info_hash
                """,
                [
                    ItemStatus.DOWNLOADING,
                    t.hash,
                    self.config.node_id,
                    ItemStatus.REMOVED_FROM_DOWNLOAD_CLIENT,
                ],
            )
        if restored:
            logger.info("reclaimed job for torrent {}", t.hash)
            return

        logger.info("{} not managed, deleting from client", t.hash)
        self.client.torrents_delete(torrent_hashes=t.hash, delete_files=True)
        self._delete_torrent_files(t.hash)

    def __fix_file_selection(self, t: Torrent, selected_index: list[int], is_bdmv: bool) -> None:
        """Fix file priorities for torrents using the pre-computed selected_index."""
        self.__fix_file_selection_by_hash(t.hash, selected_index, is_bdmv, t.name)

    def __fix_file_selection_by_hash(
        self, info_hash: str, selected_index: list[int], is_bdmv: bool, name: str = ""
    ) -> None:
        """Fix file priorities using selected_index from the database."""
        files = self.client.torrents_files(torrent_hash=info_hash)
        if len(files) <= 1:
            return

        if is_bdmv:
            if not selected_index:
                logger.warning(
                    "bdmv torrent {} has no selectable disc, skipping file selection",
                    name or info_hash,
                )
                return
            keep = set(selected_index)
            file_ids = [f.index for f in files if f.index not in keep and f.priority != 0]
            if file_ids:
                logger.info("fixing bdmv file selection for torrent {}", name or info_hash)
                self.client.torrents_file_priority(
                    torrent_hash=info_hash,
                    file_ids=file_ids,
                    priority=0,
                )
            return

        if not selected_index:
            logger.warning(
                "torrent {} has no selected file (no video file found), skipping file selection",
                name or info_hash,
            )
            return
        keep_idx = selected_index[0]
        file_ids = [f.index for f in files if f.index != keep_idx and f.priority != 0]
        if file_ids:
            logger.info("fixing file selection for torrent {}", name or info_hash)
        self.client.torrents_file_priority(
            torrent_hash=info_hash,
            file_ids=file_ids,
            priority=0,
        )

    def __process_completed_torrent(self, t: Torrent, meta: JobMeta) -> None:
        """Process a completed torrent: extract mediainfo and update DB status."""
        files = self.client.torrents_files(torrent_hash=t.hash)

        if not meta.selected_index:
            logger.error(
                "torrent {} has empty selected_index, cannot process (no video file selected)",
                t.name,
            )
            self.__update_job_status(
                status=ItemStatus.FAILED,
                info_hash=t.hash,
                failed_reason="no video file selected (selected_index is empty)",
            )
            self.client.torrents_add_tags(tags=[BT_TAG_PROCESS_ERROR], torrent_hashes=t.hash)
            self._delete_torrent_with_retry(t.hash)
            return

        selected_index = meta.selected_index
        is_bdmv = meta.is_bdmv

        # Update job progress before potentially slow mediainfo extraction
        self.db.execute(
            "update job set progress=1, dlspeed=0, eta=0, updated_at=current_timestamp "
            "where info_hash=$1 and node_id=$2",
            [t.hash, self.config.node_id],
        )

        cached = self._mediainfo_cache.get(t.hash)
        if cached is not None:
            logger.info("reusing cached mediainfo for torrent {}", t.name)
            media_info, hard_code_subtitle = cached
        else:
            try:
                if is_bdmv:
                    selected_files = [f for f in files if f.index in selected_index]
                    active_objs = [
                        File(length=f.size, path=tuple(f.name.split("/"))) for f in selected_files
                    ]
                    media_info, hard_code_subtitle = self.__extract_bdmv_mediainfo(
                        active_objs, t.save_path
                    )
                else:
                    target = next((f for f in files if f.index == selected_index[0]), None)
                    if target is None:
                        raise Exception(
                            f"selected file index {selected_index[0]} not found in torrent files"
                        )
                    media_info, hard_code_subtitle = self.__extract_regular_mediainfo(
                        target, t.save_path
                    )
            except Exception as e:
                logger.error("failed to process local torrent {}: {}", t.name, e)
                self.__update_job_status(
                    status=ItemStatus.FAILED,
                    info_hash=t.hash,
                    failed_reason=format_exc(e),
                )
                self.client.torrents_add_tags(tags=[BT_TAG_PROCESS_ERROR], torrent_hashes=t.hash)
                self._delete_torrent_with_retry(t.hash)
                return
            self._mediainfo_cache[t.hash] = (media_info, hard_code_subtitle)

        debug_info = self.__job_debug_info(t)

        with (
            self.db.connection() as conn,
            conn.transaction(),
        ):
            conn.execute(
                """
                    update thread set mediainfo = $1, generated_mediainfo_at = current_timestamp, hard_coded_subtitle = $2 where info_hash = $3
                    """,
                [
                    media_info.replace("\x00", ""),
                    hard_code_subtitle,
                    t.hash,
                ],
            )
            conn.execute(
                """update job set status = $1, failed_reason = '', updated_at = current_timestamp,
                   completed_at = current_timestamp, debug_info = $4
                   where info_hash = $2 and node_id = $3""",
                [ItemStatus.DONE, t.hash, self.config.node_id, debug_info],
            )
        self._delete_torrent_with_retry(t.hash)
        self._mediainfo_cache.pop(t.hash, None)

    def __extract_bdmv_mediainfo(self, active_objs: list[File], save_path: str) -> tuple[str, bool]:
        """Extract BDMV mediainfo from selected disc files.

        Finds a BDMV marker file among the active files and derives the disc
        path from it. Returns (media_info, hard_coded_subtitle).
        """
        disc_path = bdmv_disc_path(active_objs, save_path)
        media_info = extract_bdinfo_from_dir(self.bdinfo_bin, Path(disc_path))
        return media_info, False

    def __extract_regular_mediainfo(
        self, selected_file: TorrentFile, save_path: str
    ) -> tuple[str, bool]:
        """Extract mediainfo from the selected video file.

        Returns (media_info, hard_coded_subtitle).
        """
        path = Path(save_path, selected_file.name)
        media_info = extract_mediainfo_from_file(self.mediainfo_bin, path)
        hard_code_subtitle = check_hardcode_chinese_subtitle(
            self.ffprobe_bin, self.ffmpeg_bin, path
        )
        return media_info, hard_code_subtitle

    def _delete_torrent_with_retry(self, info_hash: str) -> None:
        for attempt in range(3):
            try:
                self.client.torrents_delete(torrent_hashes=info_hash, delete_files=True)
                self._delete_torrent_files(info_hash)
                return
            except Exception as e:
                logger.warning(
                    "failed to delete torrent {} (attempt {}/3): {}, will retry",
                    info_hash,
                    attempt + 1,
                    e,
                )
                if attempt < 2:
                    time.sleep(2)
        logger.error("failed to delete torrent {} after 3 attempts, skipping cleanup", info_hash)

    def _has_pending_download(self) -> bool:
        return (
            self.db.fetch_val(
                _has_pending_query(self.config),
                [self.config.single_torrent_size_limit, EXCLUDED_CATEGORY],
            )
            is not None
        )

    def __pick_and_add_jobs(self) -> PickContext:
        logger.info("__pick_and_add_jobs")

        torrents = self.client.torrents_info()
        current_total_size = sum(t.size for t in torrents)

        left_size = int(self.config.total_process_size) - current_total_size

        if left_size <= 0:
            logger.info(
                "no space left: current={} total_limit={} left={}",
                human_readable_size(current_total_size),
                human_readable_size(self.config.total_process_size),
                human_readable_size(left_size),
            )
            # The pick query has not run yet, so has_pending must be checked
            # explicitly — __maybe_evict_slowest() only runs when it is true.
            return PickContext(no_space=True, has_pending=self._has_pending_download())

        max_count = self.config.max_downloading_count
        if max_count > 0:
            current_active = len(torrents)
            pick_limit = min(max(0, max_count - current_active), 100)
            if pick_limit == 0:
                logger.info(
                    "at active count limit: active={} limit={}",
                    current_active,
                    max_count,
                )
                # See the comment above the no-space return.
                return PickContext(no_space=True, has_pending=self._has_pending_download())
        else:
            pick_limit = 100

        picked: list[tuple[int, str]] = []
        has_pending = False
        no_space = False

        with (
            self.db.connection() as conn,
            conn.transaction() as _,
        ):
            params: list[Any] = [
                self.config.single_torrent_size_limit,
                EXCLUDED_CATEGORY,
                pick_limit,
            ]

            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(_pick_query(self.config), params)
                rows: list[dict[str, Any]] = cur.fetchall()

            logger.info("fetch {} rows", len(rows))
            if not rows:
                logger.info("skip pick: no pending download threads")
                return PickContext()

            if self.thread_filter_template is not None:
                before_count = len(rows)
                rows = [
                    row
                    for row in rows
                    if self.thread_filter_template.render(thread=row).strip() == "true"
                ]
                if not rows:
                    logger.info(
                        "skip pick: thread filter rejected all {} rows",
                        before_count,
                    )
                    return PickContext()

            info_hash_to_selected_index: dict[str, list[int]] = {
                row["info_hash"]: row["selected_index"] for row in rows
            }

            has_pending = True

            for row in rows:
                tid = row["tid"]
                info_hash = row["info_hash"]
                selected_size = row["selected_size"]
                if left_size - selected_size <= 0:
                    logger.info(
                        "skip tid={} selected_size={} left_size={}: too large",
                        tid,
                        human_readable_size(selected_size),
                        human_readable_size(left_size),
                    )
                    no_space = True
                    break

                conn.execute(
                    """
                    insert into job (tid, node_id, info_hash, start_download_time, updated_at, status, eta)
                    VALUES ($1, $2, $3, current_timestamp, current_timestamp, $4, $5)
                    """,
                    [
                        tid,
                        self.config.node_id,
                        info_hash,
                        ItemStatus.DOWNLOADING,
                        ETA_INF,
                    ],
                )
                left_size -= selected_size
                picked.append((tid, info_hash))

        if not picked:
            logger.info("pick 0 items: left_size={}", human_readable_size(left_size))
        else:
            logger.info("pick {} items", len(picked))

        # add to download client outside the lock to avoid blocking other nodes
        for i, (tid, info_hash) in enumerate(picked, 1):
            self._report_status(f"adding:{i}/{len(picked)}:{tid}")
            selected_index = info_hash_to_selected_index[info_hash]

            try:
                self.__add_torrent(tid, info_hash, selected_index)
            except TimeoutError, ConnectionRefusedError:
                logger.warning("transient error adding torrent tid={}, will retry", tid)
                self.db.execute(
                    "delete from job where tid = $1 and node_id = $2",
                    [tid, self.config.node_id],
                )
                continue
            except Exception as e:
                logger.exception("failed to add torrent tid={}: {}", tid, e)
                self.__update_job_status(
                    status=ItemStatus.FAILED, tid=tid, failed_reason=format_exc(e)
                )
                with contextlib.suppress(TorrentNotFoundError):
                    self.client.torrents_delete(torrent_hashes=info_hash, delete_files=True)
                self._delete_torrent_files(info_hash)
                continue

            self.client.torrents_add_tags(tags=[BT_TAG_FILE_SELECTED], torrent_hashes=info_hash)
            self.client.torrents_set_download_limit(limit=0, torrent_hashes=info_hash)
            self.client.torrents_resume(torrent_hashes=info_hash)
            time.sleep(1)
        return PickContext(picked=len(picked), has_pending=has_pending, no_space=no_space)

    def __maybe_evict_slowest(self) -> None:
        torrents = self.client.torrents_info()
        if not torrents:
            return

        downloading = [
            t
            for t in torrents
            if t.state not in (TorrentState.PAUSED, TorrentState.UPLOADING, TorrentState.ERRORED)
        ]
        if not downloading:
            return

        limit = int(self.config.min_download_speed)
        total_speed = sum(t.dlspeed for t in downloading)
        if total_speed >= limit:
            return

        now = datetime.now(tz=TZ_SHANGHAI)
        cutoff = (now - timedelta(hours=24)).timestamp()

        # Get start_download_time for all downloading torrents in one query
        hashes = [t.hash for t in downloading]
        rows = self.db.fetch_all(
            "select info_hash, start_download_time from job where info_hash = any($1) and node_id = $2",
            [hashes, self.config.node_id],
        )
        start_times: dict[str, datetime] = {}
        for row in rows:
            if row[1] is not None:
                start_times[row[0]] = row[1]

        # Sort by speed ascending, then by progress ascending (0 first), then by start time ascending
        def eviction_key(t: Torrent) -> tuple[float, float, datetime]:
            # Get start_download_time from cache
            start_time = start_times.get(t.hash)
            # If no start_time found, use a very old time to prioritize eviction
            if start_time is None:
                start_time = datetime.min.replace(tzinfo=TZ_SHANGHAI)

            # Calculate progress (0.0 if size is 0, otherwise completed/size)
            progress = t.completed / t.size if t.size > 0 else 0.0

            # Return tuple for sorting: (speed, progress, start_time)
            # Lower speed, lower progress (0 first), earlier start_time are prioritized for eviction
            return (t.dlspeed, progress, start_time)

        # Find the torrent to evict using the new criteria
        to_evict = min(downloading, key=eviction_key)

        # Check if the torrent has been downloading for at least 24h
        start_time = start_times.get(to_evict.hash)
        if start_time is None or start_time.timestamp() > cutoff:
            return

        info_hash = to_evict.hash
        avg_speed = to_evict.dlspeed
        progress = to_evict.completed / to_evict.size if to_evict.size > 0 else 0.0

        logger.info(
            "evicting slowest torrent {} (avg_speed={:.0f} B/s, progress={:.2f}, limit={} B/s)",
            info_hash,
            avg_speed,
            progress,
            limit,
        )
        self.__update_job_status(
            status=ItemStatus.REMOVED_FROM_DOWNLOAD_CLIENT,
            info_hash=info_hash,
            removed_reason="slow_download",
        )
        self.db.execute(
            "update thread set torrent_invalid = 'stalled' where info_hash = $1",
            [info_hash],
        )
        self.client.torrents_delete(torrent_hashes=info_hash, delete_files=True)
        self._delete_torrent_files(info_hash)

    def __add_torrent(
        self,
        tid: int,
        info_hash: str,
        selected_index: list[int] | None = None,
    ) -> None:
        tc = self._get_torrent_content(tid)
        if not tc:
            self.__update_job_status(
                status=ItemStatus.FAILED,
                tid=tid,
                failed_reason="torrent content not found",
            )
            return

        tc = set_torrent_comment(tc, f"https://{MTeamDomain}/detail/{tid}")
        logger.info("added torrent tid={} info_hash={}", tid, info_hash)

        r = self.client.torrents_add(
            torrent_files=[tc],
            save_path=os.path.join(self.config.download_path, info_hash),
            use_auto_torrent_management=False,
            tags=[BT_TAG_DOWNLOADING],
            download_limit=1,
            is_sequential_download=True,
            selected_files=selected_index,
        )
        if r != "Ok.":
            self.__update_job_status(
                status=ItemStatus.FAILED, tid=tid, failed_reason="failed to add"
            )
            with contextlib.suppress(TorrentNotFoundError):
                self.client.torrents_delete(torrent_hashes=info_hash, delete_files=True)
            self._delete_torrent_files(info_hash)
            return

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Mapping, Sequence, TypeVar


T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class CrawlTask:
    """A single unit of crawl work persisted in the frontier."""

    url: str
    origin_url: str
    depth: int
    max_depth: int
    parent_url: str | None = None


@dataclass(frozen=True, slots=True)
class Posting:
    """A search posting row loaded from the inverted index."""

    term: str
    url: str
    origin_url: str
    depth: int
    term_frequency: int
    title: str | None


@dataclass(frozen=True, slots=True)
class QueueStats:
    """Aggregated counts for crawl frontier states."""

    pending: int
    processing: int
    done: int
    failed: int


class CrawlDatabase:
    """
    Thin SQLite service layer.

    Each thread gets its own connection so the HTTP server, search engine, and
    crawler workers can all talk to SQLite safely. WAL mode allows readers to
    keep serving search queries while writers update the index.
    """

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = Path(database_path)
        self._thread_local = threading.local()
        self._write_lock = threading.RLock()
        self._connections: list[sqlite3.Connection] = []
        self._connections_lock = threading.Lock()

    def initialize(self) -> None:
        """Create the schema and indexes when the application boots."""

        def operation(connection: sqlite3.Connection) -> None:
            connection.executescript(
                """
                PRAGMA journal_mode = WAL;
                PRAGMA synchronous = NORMAL;
                PRAGMA foreign_keys = ON;
                PRAGMA busy_timeout = 30000;

                CREATE TABLE IF NOT EXISTS visited_urls (
                    url TEXT PRIMARY KEY,
                    origin_url TEXT NOT NULL,
                    depth INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    http_status INTEGER,
                    error TEXT,
                    visited_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS crawl_queue (
                    url TEXT PRIMARY KEY,
                    origin_url TEXT NOT NULL,
                    depth INTEGER NOT NULL,
                    max_depth INTEGER NOT NULL,
                    parent_url TEXT,
                    status TEXT NOT NULL,
                    enqueued_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS pages (
                    url TEXT PRIMARY KEY,
                    origin_url TEXT NOT NULL,
                    depth INTEGER NOT NULL,
                    title TEXT,
                    content TEXT NOT NULL,
                    crawled_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS inverted_index (
                    term TEXT NOT NULL,
                    url TEXT NOT NULL,
                    origin_url TEXT NOT NULL,
                    depth INTEGER NOT NULL,
                    term_frequency INTEGER NOT NULL,
                    PRIMARY KEY (term, url),
                    FOREIGN KEY (url) REFERENCES pages(url) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_crawl_queue_status
                    ON crawl_queue(status, depth, enqueued_at);

                CREATE INDEX IF NOT EXISTS idx_visited_status
                    ON visited_urls(status);

                CREATE INDEX IF NOT EXISTS idx_inverted_index_term
                    ON inverted_index(term);

                CREATE INDEX IF NOT EXISTS idx_inverted_index_url
                    ON inverted_index(url);
                """
            )

        self._run_write(operation)

    def enqueue_url(self, task: CrawlTask) -> bool:
        """
        Persist a new frontier item if it has never been seen before.

        The queue table keeps historical rows so a URL can never be inserted
        twice, even across process restarts.
        """

        now = self._now()

        def operation(connection: sqlite3.Connection) -> bool:
            exists = connection.execute(
                """
                SELECT 1
                FROM visited_urls
                WHERE url = ?
                UNION
                SELECT 1
                FROM crawl_queue
                WHERE url = ?
                LIMIT 1
                """,
                (task.url, task.url),
            ).fetchone()
            if exists is not None:
                return False

            connection.execute(
                """
                INSERT INTO crawl_queue (
                    url,
                    origin_url,
                    depth,
                    max_depth,
                    parent_url,
                    status,
                    enqueued_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)
                """,
                (
                    task.url,
                    task.origin_url,
                    task.depth,
                    task.max_depth,
                    task.parent_url,
                    now,
                    now,
                ),
            )
            return True

        return self._run_write(operation)

    def load_pending_tasks(
        self,
        limit: int | None = None,
        include_processing: bool = True,
    ) -> list[CrawlTask]:
        """
        Restore unfinished crawl work after a restart.

        Items marked as `processing` are also restored because the previous
        process may have crashed while handling them.
        """

        connection = self._get_connection()
        statuses = ["pending"]
        if include_processing:
            statuses.append("processing")

        placeholders = ", ".join("?" for _ in statuses)
        sql = f"""
            SELECT url, origin_url, depth, max_depth, parent_url
            FROM crawl_queue
            WHERE status IN ({placeholders})
            ORDER BY depth ASC, enqueued_at ASC
        """
        parameters: list[str | int] = list(statuses)
        if limit is not None:
            sql += " LIMIT ?"
            parameters.append(limit)

        rows = connection.execute(sql, parameters).fetchall()
        return [
            CrawlTask(
                url=row["url"],
                origin_url=row["origin_url"],
                depth=row["depth"],
                max_depth=row["max_depth"],
                parent_url=row["parent_url"],
            )
            for row in rows
        ]

    def reset_processing_tasks(self) -> None:
        """Return interrupted in-flight work to the pending frontier on restart."""

        def operation(connection: sqlite3.Connection) -> None:
            connection.execute(
                """
                UPDATE crawl_queue
                SET status = 'pending', updated_at = ?
                WHERE status = 'processing'
                """,
                (self._now(),),
            )

        self._run_write(operation)

    def mark_task_processing(self, url: str) -> None:
        """Move a frontier item from pending to processing."""

        def operation(connection: sqlite3.Connection) -> None:
            connection.execute(
                """
                UPDATE crawl_queue
                SET status = 'processing', updated_at = ?
                WHERE url = ?
                """,
                (self._now(), url),
            )

        self._run_write(operation)

    def mark_task_completed(
        self,
        task: CrawlTask,
        title: str | None,
        content: str,
        term_frequencies: Mapping[str, int],
        http_status: int,
    ) -> None:
        """Persist a parsed page, its postings, and the completed crawl state."""

        now = self._now()

        def operation(connection: sqlite3.Connection) -> None:
            connection.execute(
                """
                INSERT INTO pages (url, origin_url, depth, title, content, crawled_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    origin_url = excluded.origin_url,
                    depth = excluded.depth,
                    title = excluded.title,
                    content = excluded.content,
                    crawled_at = excluded.crawled_at
                """,
                (task.url, task.origin_url, task.depth, title, content, now),
            )
            connection.execute(
                "DELETE FROM inverted_index WHERE url = ?",
                (task.url,),
            )
            connection.executemany(
                """
                INSERT INTO inverted_index (
                    term,
                    url,
                    origin_url,
                    depth,
                    term_frequency
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                [
                    (
                        term,
                        task.url,
                        task.origin_url,
                        task.depth,
                        frequency,
                    )
                    for term, frequency in term_frequencies.items()
                ],
            )
            connection.execute(
                """
                INSERT INTO visited_urls (
                    url,
                    origin_url,
                    depth,
                    status,
                    http_status,
                    error,
                    visited_at
                )
                VALUES (?, ?, ?, 'done', ?, NULL, ?)
                ON CONFLICT(url) DO UPDATE SET
                    origin_url = excluded.origin_url,
                    depth = excluded.depth,
                    status = excluded.status,
                    http_status = excluded.http_status,
                    error = excluded.error,
                    visited_at = excluded.visited_at
                """,
                (task.url, task.origin_url, task.depth, http_status, now),
            )
            connection.execute(
                """
                UPDATE crawl_queue
                SET status = 'done', updated_at = ?
                WHERE url = ?
                """,
                (now, task.url),
            )

        self._run_write(operation)

    def mark_task_skipped(
        self,
        task: CrawlTask,
        reason: str,
        http_status: int | None = None,
    ) -> None:
        """
        Record a non-indexed crawl outcome.

        This still counts as visited so the crawler does not keep retrying a
        binary resource or permanently failing page.
        """

        self._finish_without_page(
            task=task,
            visit_status="skipped",
            queue_status="done",
            error=reason,
            http_status=http_status,
        )

    def mark_task_failed(
        self,
        task: CrawlTask,
        error: str,
        http_status: int | None = None,
    ) -> None:
        """Persist a failed crawl attempt."""

        self._finish_without_page(
            task=task,
            visit_status="failed",
            queue_status="failed",
            error=error,
            http_status=http_status,
        )

    def fetch_postings(self, terms: Sequence[str]) -> list[Posting]:
        """Fetch all postings for the requested query terms."""

        if not terms:
            return []

        placeholders = ", ".join("?" for _ in terms)
        connection = self._get_connection()
        rows = connection.execute(
            f"""
            SELECT
                inverted_index.term,
                inverted_index.url,
                inverted_index.origin_url,
                inverted_index.depth,
                inverted_index.term_frequency,
                pages.title
            FROM inverted_index
            LEFT JOIN pages ON pages.url = inverted_index.url
            WHERE inverted_index.term IN ({placeholders})
            ORDER BY inverted_index.url ASC
            """,
            list(terms),
        ).fetchall()
        return [
            Posting(
                term=row["term"],
                url=row["url"],
                origin_url=row["origin_url"],
                depth=row["depth"],
                term_frequency=row["term_frequency"],
                title=row["title"],
            )
            for row in rows
        ]

    def get_queue_stats(self) -> QueueStats:
        """Return aggregated crawl progress counters used by the dashboard."""

        connection = self._get_connection()
        row = connection.execute(
            """
            SELECT
                SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) AS pending_count,
                SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) AS processing_count,
                SUM(CASE WHEN status = 'done' THEN 1 ELSE 0 END) AS done_count,
                SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_count
            FROM crawl_queue
            """
        ).fetchone()
        return QueueStats(
            pending=int(row["pending_count"] or 0),
            processing=int(row["processing_count"] or 0),
            done=int(row["done_count"] or 0),
            failed=int(row["failed_count"] or 0),
        )

    def close(self) -> None:
        """Close all known SQLite connections during application shutdown."""

        with self._connections_lock:
            for connection in self._connections:
                try:
                    connection.close()
                except sqlite3.Error:
                    pass
            self._connections.clear()
        self._thread_local.connection = None

    def _finish_without_page(
        self,
        task: CrawlTask,
        visit_status: str,
        queue_status: str,
        error: str,
        http_status: int | None,
    ) -> None:
        """Shared transaction for skipped and failed crawl outcomes."""

        now = self._now()

        def operation(connection: sqlite3.Connection) -> None:
            connection.execute(
                """
                INSERT INTO visited_urls (
                    url,
                    origin_url,
                    depth,
                    status,
                    http_status,
                    error,
                    visited_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    origin_url = excluded.origin_url,
                    depth = excluded.depth,
                    status = excluded.status,
                    http_status = excluded.http_status,
                    error = excluded.error,
                    visited_at = excluded.visited_at
                """,
                (
                    task.url,
                    task.origin_url,
                    task.depth,
                    visit_status,
                    http_status,
                    error,
                    now,
                ),
            )
            connection.execute(
                """
                UPDATE crawl_queue
                SET status = ?, updated_at = ?
                WHERE url = ?
                """,
                (queue_status, now, task.url),
            )

        self._run_write(operation)

    def _run_write(self, operation: Callable[[sqlite3.Connection], T]) -> T:
        """Serialize a write transaction on the current thread-local connection."""

        with self._write_lock:
            connection = self._get_connection()
            result = operation(connection)
            connection.commit()
            return result

    def _get_connection(self) -> sqlite3.Connection:
        """Create one SQLite connection per thread on first use."""

        connection = getattr(self._thread_local, "connection", None)
        if connection is None:
            self.database_path.parent.mkdir(parents=True, exist_ok=True)
            connection = sqlite3.connect(
                self.database_path,
                timeout=30.0,
                isolation_level="DEFERRED",
                check_same_thread=False,
            )
            connection.row_factory = sqlite3.Row
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA busy_timeout = 30000")
            self._thread_local.connection = connection
            with self._connections_lock:
                self._connections.append(connection)
        return connection

    @staticmethod
    def _now() -> str:
        """Return a stable UTC timestamp for persistence records."""

        return datetime.now(timezone.utc).isoformat(timespec="milliseconds")

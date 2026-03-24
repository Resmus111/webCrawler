from __future__ import annotations

import asyncio
import logging
import re
import socket
import threading
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from dataclasses import dataclass
from html.parser import HTMLParser
from typing import Any, Callable, TypeVar

from db import CrawlDatabase, CrawlTask


TERM_PATTERN = re.compile(r"[a-z0-9]+")
LOGGER = logging.getLogger(__name__)
T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class CrawlerConfig:
    """Runtime knobs for concurrency, timeouts, and frontier pressure."""

    max_concurrent_requests: int = 8
    worker_count: int = 8
    queue_size: int = 128
    request_timeout_seconds: float = 10.0
    max_download_bytes: int = 1_000_000
    user_agent: str = (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    )


@dataclass(frozen=True, slots=True)
class FetchResult:
    """The raw HTTP payload returned by urllib."""

    url: str
    status_code: int
    content_type: str
    body: str


@dataclass(frozen=True, slots=True)
class ParsedDocument:
    """The structured HTML content extracted from a page."""

    title: str | None
    text: str
    links: list[str]


class DNSResolutionError(RuntimeError):
    """Raised when hostname resolution fails and should be handled quietly."""


class HTMLDocumentParser(HTMLParser):
    """
    Minimal HTML parser using the Python standard library only.

    It extracts visible text plus anchor links while skipping script/style-like
    content that should not affect search relevance.
    """

    def __init__(self, base_url: str) -> None:
        super().__init__(convert_charrefs=True)
        self.base_url = base_url
        self.title: list[str] = []
        self.text_chunks: list[str] = []
        self.links: list[str] = []
        self._ignored_tag_depth = 0
        self._in_title = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"script", "style", "noscript"}:
            self._ignored_tag_depth += 1
            return

        if tag == "title":
            self._in_title = True
            return

        if tag != "a":
            return

        attributes = dict(attrs)
        href = attributes.get("href")
        if href is None:
            return

        normalized = normalize_url(href, self.base_url)
        if normalized is not None:
            self.links.append(normalized)

    def handle_endtag(self, tag: str) -> None:
        if tag in {"script", "style", "noscript"} and self._ignored_tag_depth > 0:
            self._ignored_tag_depth -= 1
        elif tag == "title":
            self._in_title = False

    def handle_data(self, data: str) -> None:
        if self._ignored_tag_depth > 0:
            return

        cleaned = " ".join(data.split())
        if not cleaned:
            return

        if self._in_title:
            self.title.append(cleaned)
        else:
            self.text_chunks.append(cleaned)


def normalize_url(raw_url: str, base_url: str | None = None) -> str | None:
    """Resolve relative URLs and keep only crawlable HTTP(S) targets."""

    candidate = urllib.parse.urljoin(base_url, raw_url) if base_url else raw_url
    parsed = urllib.parse.urlparse(candidate)
    if parsed.scheme.lower() not in {"http", "https"}:
        return None
    netloc = parsed.netloc.lower()
    path = parsed.path or "/"
    if path != "/" and path.endswith("/"):
        path = path[:-1]
    normalized = parsed._replace(
        scheme=parsed.scheme.lower(),
        netloc=netloc,
        path=path,
        fragment="",
    )
    return urllib.parse.urlunparse(normalized)


def tokenize_text(text: str) -> Counter[str]:
    """Turn page text into term frequencies for the inverted index."""

    return Counter(TERM_PATTERN.findall(text.lower()))


class AsyncCrawler:
    """
    Concurrent BFS crawler built around asyncio.

    The crawler runs on its own event loop in a background thread so the HTTP
    server can stay responsive while indexing happens continuously.
    """

    def __init__(self, database: CrawlDatabase, config: CrawlerConfig) -> None:
        self._database = database
        self._config = config
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._frontier: asyncio.Queue[CrawlTask] | None = None
        self._frontier_refill_task: asyncio.Task[None] | None = None
        self._frontier_urls: set[str] = set()
        self._workers: list[asyncio.Task[None]] = []
        self._request_semaphore: asyncio.Semaphore | None = None
        self.db_lock: asyncio.Lock | None = None
        self._ready = threading.Event()
        self._metrics_lock = threading.Lock()
        self._active_requests = 0
        self._queue_depth = 0
        self._throttle_events = 0
        self._last_backpressure_reason = "Idle"

    def start(self) -> None:
        """Boot the crawler event loop thread exactly once."""

        if self._thread is not None:
            return

        self._thread = threading.Thread(
            target=self._run_loop,
            name="async-crawler",
            daemon=True,
        )
        self._thread.start()
        self._ready.wait(timeout=10.0)

    def stop(self) -> None:
        """Gracefully shut down workers and stop the event loop."""

        if self._loop is None or self._thread is None:
            return

        future = asyncio.run_coroutine_threadsafe(self._shutdown_async(), self._loop)
        future.result(timeout=10.0)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(timeout=10.0)
        self._thread = None
        self._loop = None
        self._frontier = None
        self._workers.clear()

    def index(self, origin_url: str, max_depth: int) -> dict[str, Any]:
        """
        Schedule a new crawl root from the HTTP thread.

        The method blocks only long enough to persist the seed and inject it
        into the bounded async frontier.
        """

        if max_depth < 0:
            raise ValueError("Depth must be zero or greater.")

        normalized_origin = normalize_url(origin_url)
        if normalized_origin is None:
            raise ValueError("Only absolute HTTP(S) URLs are supported.")

        if self._loop is None:
            raise RuntimeError("Crawler loop is not running.")

        future = asyncio.run_coroutine_threadsafe(
            self._enqueue_root(normalized_origin, max_depth),
            self._loop,
        )
        return future.result(timeout=15.0)

    def metrics(self) -> dict[str, Any]:
        """Collect dashboard metrics from memory and SQLite."""

        queue_stats = self._database.get_queue_stats()
        with self._metrics_lock:
            active_requests = self._active_requests
            queue_depth = self._queue_depth
            throttle_events = self._throttle_events
            last_reason = self._last_backpressure_reason

        is_throttled = (
            queue_depth >= self._config.queue_size
            or active_requests >= self._config.max_concurrent_requests
        )
        if queue_depth >= self._config.queue_size:
            throttle_status = "Queue saturated: producers are waiting for space."
        elif active_requests >= self._config.max_concurrent_requests:
            throttle_status = "HTTP concurrency cap engaged."
        else:
            throttle_status = "Healthy: queue and request pressure are below limits."

        return {
            "processed_urls": queue_stats.done + queue_stats.failed,
            "queued_urls": queue_stats.pending + queue_stats.processing,
            "current_queue_depth": queue_depth,
            "queue_capacity": self._config.queue_size,
            "active_requests": active_requests,
            "max_concurrent_requests": self._config.max_concurrent_requests,
            "throttle_events": throttle_events,
            "throttle_status": throttle_status,
            "last_backpressure_reason": last_reason,
            "db_pending": queue_stats.pending,
            "db_processing": queue_stats.processing,
            "db_done": queue_stats.done,
            "db_failed": queue_stats.failed,
            "worker_count": self._config.worker_count,
            "is_throttled": is_throttled,
        }

    def _run_loop(self) -> None:
        """Thread entry point that owns the crawler event loop."""

        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._frontier = asyncio.Queue(maxsize=self._config.queue_size)
        self._request_semaphore = asyncio.Semaphore(self._config.max_concurrent_requests)
        self.db_lock = asyncio.Lock()
        self._loop.create_task(self._bootstrap_async())
        self._ready.set()
        try:
            self._loop.run_forever()
        finally:
            pending = asyncio.all_tasks(self._loop)
            for task in pending:
                task.cancel()
            if pending:
                self._loop.run_until_complete(
                    asyncio.gather(*pending, return_exceptions=True)
                )
            self._loop.close()

    async def _bootstrap_async(self) -> None:
        """Start workers first, then refill the in-memory frontier from SQLite."""

        self._workers = [
            asyncio.create_task(self._worker(worker_id))
            for worker_id in range(self._config.worker_count)
        ]

        await self._write_db(self._database.reset_processing_tasks)
        await self._refill_frontier(include_processing=False)
        self._frontier_refill_task = asyncio.create_task(self._refill_frontier_loop())

    async def _shutdown_async(self) -> None:
        """Cancel workers and stop the loop after outstanding tasks settle."""

        if self._frontier_refill_task is not None:
            self._frontier_refill_task.cancel()
            await asyncio.gather(self._frontier_refill_task, return_exceptions=True)
            self._frontier_refill_task = None
        for worker in self._workers:
            worker.cancel()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)

    async def _enqueue_root(self, origin_url: str, max_depth: int) -> dict[str, Any]:
        """Persist and schedule a new crawl root."""

        task = CrawlTask(
            url=origin_url,
            origin_url=origin_url,
            depth=0,
            max_depth=max_depth,
            parent_url=None,
        )
        inserted = await self._write_db(self._database.enqueue_url, task)
        if inserted:
            self._push_frontier(task, reason="Accepted new crawl root.")
        return {
            "accepted": inserted,
            "url": origin_url,
            "max_depth": max_depth,
            "message": (
                "Indexing scheduled."
                if inserted
                else "URL was already indexed or queued earlier."
            ),
        }

    async def _worker(self, worker_id: int) -> None:
        """Consume crawl tasks forever until the crawler shuts down."""

        _ = worker_id
        if self._frontier is None or self._request_semaphore is None:
            return

        while True:
            task = await self._frontier.get()
            self._set_queue_depth(self._frontier.qsize())
            try:
                await self._write_db(self._database.mark_task_processing, task.url)
                await asyncio.sleep(0.5)
                await self._process_task(task)
            except asyncio.CancelledError:
                raise
            except DNSResolutionError as exc:
                try:
                    await self._write_db(
                        self._database.mark_task_failed,
                        task,
                        str(exc),
                        None,
                    )
                except Exception:
                    LOGGER.exception("Failed to persist DNS failure for %s", task.url)
            except Exception as exc:
                LOGGER.exception(
                    "Worker %s failed while processing %s",
                    worker_id,
                    task.url,
                )
                try:
                    await self._write_db(
                        self._database.mark_task_failed,
                        task,
                        f"Worker failure: {exc}",
                        None,
                    )
                except Exception:
                    LOGGER.exception("Failed to persist crawl failure for %s", task.url)
            finally:
                self._frontier_urls.discard(task.url)
                self._frontier.task_done()
                self._set_queue_depth(self._frontier.qsize())

    async def _process_task(self, task: CrawlTask) -> None:
        """Fetch, parse, index, and expand one URL."""

        fetch_result = await self._fetch_document(task.url)
        if fetch_result is None:
            await self._write_db(
                self._database.mark_task_failed,
                task,
                "Fetch skipped due to network error.",
                None,
            )
            return

        if "text/html" not in fetch_result.content_type.lower():
            await self._write_db(
                self._database.mark_task_skipped,
                task,
                f"Skipped non-HTML content type: {fetch_result.content_type}",
                fetch_result.status_code,
            )
            return

        document = self._parse_document(fetch_result.url, fetch_result.body)
        term_frequencies = tokenize_text(document.text)
        await self._write_db(
            self._database.mark_task_completed,
            task,
            document.title,
            document.text,
            term_frequencies,
            fetch_result.status_code,
        )

        if task.depth >= task.max_depth:
            return

        for link in document.links:
            child_task = CrawlTask(
                url=link,
                origin_url=task.origin_url,
                depth=task.depth + 1,
                max_depth=task.max_depth,
                parent_url=task.url,
            )
            inserted = await self._write_db(self._database.enqueue_url, child_task)
            if inserted:
                self._push_frontier(
                    child_task,
                    reason=f"Discovered child at depth {child_task.depth}.",
                )

    def _push_frontier(self, task: CrawlTask, reason: str) -> bool:
        """Enqueue a task into the bounded in-memory frontier without blocking workers."""

        if self._frontier is None:
            raise RuntimeError("Crawler frontier has not been initialized yet.")

        if task.url in self._frontier_urls:
            return False

        if self._frontier.full():
            with self._metrics_lock:
                self._throttle_events += 1
                self._last_backpressure_reason = (
                    "Frontier queue reached capacity; task stayed persisted in SQLite until space opened."
                )
            return False

        self._frontier.put_nowait(task)
        self._frontier_urls.add(task.url)
        with self._metrics_lock:
            self._last_backpressure_reason = reason
        self._set_queue_depth(self._frontier.qsize())
        return True

    async def _refill_frontier_loop(self) -> None:
        """Continuously refill the in-memory frontier from persisted pending tasks."""

        while True:
            try:
                await self._refill_frontier(include_processing=False)
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOGGER.exception("Frontier refill loop failed.")
                await asyncio.sleep(0.5)

    async def _refill_frontier(self, include_processing: bool) -> None:
        """Load runnable tasks from SQLite without blocking worker progress."""

        if self._frontier is None:
            return

        remaining_capacity = self._config.queue_size - self._frontier.qsize()
        if remaining_capacity <= 0:
            return

        tasks = await asyncio.to_thread(
            self._database.load_pending_tasks,
            max(remaining_capacity * 2, 1),
            include_processing,
        )
        for task in tasks:
            if self._frontier is None or self._frontier.full():
                break
            self._push_frontier(task, reason="Loaded pending crawl work from SQLite.")

    async def _write_db(self, operation: Callable[..., T], *args: Any) -> T:
        """Serialize SQLite writes behind one async lock to avoid write contention."""

        if self.db_lock is None:
            raise RuntimeError("Database write lock is not initialized yet.")

        async with self.db_lock:
            return await asyncio.to_thread(operation, *args)

    async def _fetch_document(self, url: str) -> FetchResult | None:
        """Run the blocking urllib request behind an asyncio semaphore."""

        if self._request_semaphore is None:
            raise RuntimeError("Request semaphore is not available.")

        async with self._request_semaphore:
            self._set_active_requests(+1)
            try:
                return await asyncio.to_thread(self._fetch_document_sync, url)
            finally:
                self._set_active_requests(-1)

    def _fetch_document_sync(self, url: str) -> FetchResult | None:
        """Blocking network fetch implemented with urllib from the standard library."""

        request = urllib.request.Request(
            url,
            headers={"User-Agent": self._config.user_agent},
            method="GET",
        )

        try:
            with urllib.request.urlopen(
                request,
                timeout=self._config.request_timeout_seconds,
            ) as response:
                content_type = response.headers.get("Content-Type", "application/octet-stream")
                status_code = int(getattr(response, "status", response.getcode()))
                raw_body = response.read(self._config.max_download_bytes)
                charset = response.headers.get_content_charset() or "utf-8"
                try:
                    body = raw_body.decode(charset, errors="replace")
                except LookupError:
                    body = raw_body.decode("utf-8", errors="replace")
                final_url = normalize_url(response.geturl()) or url
                return FetchResult(
                    url=final_url,
                    status_code=status_code,
                    content_type=content_type,
                    body=body,
                )
        except Exception as exc:
            print(f"Skipping {url} | Reason: {type(exc).__name__}")
            return None

    def _parse_document(self, page_url: str, html: str) -> ParsedDocument:
        """Extract visible text and outgoing links from HTML."""

        parser = HTMLDocumentParser(page_url)
        parser.feed(html)
        parser.close()

        title = " ".join(parser.title).strip() or None
        text = " ".join(parser.text_chunks).strip()
        deduplicated_links = list(dict.fromkeys(parser.links))
        return ParsedDocument(title=title, text=text, links=deduplicated_links)

    def _set_active_requests(self, delta: int) -> None:
        """Update live HTTP concurrency metrics."""

        with self._metrics_lock:
            self._active_requests += delta

    def _set_queue_depth(self, queue_depth: int) -> None:
        """Update live queue pressure metrics."""

        with self._metrics_lock:
            self._queue_depth = queue_depth

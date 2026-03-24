from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from crawler import AsyncCrawler, CrawlerConfig
from db import CrawlDatabase
from searcher import SearchEngine


@dataclass(frozen=True, slots=True)
class AppContext:
    """Shared application services injected into each HTTP handler."""

    database: CrawlDatabase
    crawler: AsyncCrawler
    searcher: SearchEngine
    root_dir: Path


def build_handler(context: AppContext) -> type[BaseHTTPRequestHandler]:
    """Create a request handler class bound to the current services."""

    class SearchAppHandler(BaseHTTPRequestHandler):
        app_context = context

        def do_GET(self) -> None:  # noqa: N802 - stdlib handler API
            parsed = urlparse(self.path)
            if parsed.path in {"/", "/index.html"}:
                self._serve_file(
                    self.app_context.root_dir / "index.html",
                    "text/html; charset=utf-8",
                )
                return
            if parsed.path == "/api/metrics":
                self._send_json(self.app_context.crawler.metrics())
                return
            if parsed.path == "/api/search":
                query_params = parse_qs(parsed.query)
                query = query_params.get("q", [""])[0]
                limit_value = query_params.get("limit", ["20"])[0]
                limit = self._safe_int(limit_value, default=20, minimum=1, maximum=100)
                results = self.app_context.searcher.search_detailed(query=query, limit=limit)
                self._send_json(
                    {
                        "query": query,
                        "count": len(results),
                        "results": [asdict(result) for result in results],
                    }
                )
                return
            if parsed.path == "/favicon.ico":
                self.send_response(HTTPStatus.NO_CONTENT)
                self.end_headers()
                return

            self._send_error(HTTPStatus.NOT_FOUND, "Route not found.")

        def do_POST(self) -> None:  # noqa: N802 - stdlib handler API
            parsed = urlparse(self.path)
            if parsed.path != "/api/index":
                self._send_error(HTTPStatus.NOT_FOUND, "Route not found.")
                return

            try:
                payload = self._read_json_body()
                origin_url = str(payload.get("origin", "")).strip()
                max_depth = self._safe_int(
                    payload.get("k", 0),
                    default=0,
                    minimum=0,
                    maximum=10,
                )
                response = self.app_context.crawler.index(origin_url, max_depth)
                status = HTTPStatus.ACCEPTED if response["accepted"] else HTTPStatus.OK
                self._send_json(response, status=status)
            except ValueError as exc:
                self._send_error(HTTPStatus.BAD_REQUEST, str(exc))
            except RuntimeError as exc:
                self._send_error(HTTPStatus.INTERNAL_SERVER_ERROR, str(exc))

        def log_message(self, format: str, *args: Any) -> None:
            """Keep stdout focused on explicit application messages."""

        def _serve_file(self, path: Path, content_type: str) -> None:
            if not path.exists():
                self._send_error(HTTPStatus.NOT_FOUND, f"Missing file: {path.name}")
                return
            body = path.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json_body(self) -> dict[str, Any]:
            content_length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(content_length)
            if not raw:
                return {}
            parsed = json.loads(raw.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("Expected a JSON object body.")
            return parsed

        def _send_json(
            self,
            payload: dict[str, Any],
            status: HTTPStatus = HTTPStatus.OK,
        ) -> None:
            body = json.dumps(payload, ensure_ascii=True, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_error(self, status: HTTPStatus, message: str) -> None:
            self._send_json({"error": message, "status": int(status)}, status=status)

        @staticmethod
        def _safe_int(
            value: Any,
            *,
            default: int,
            minimum: int,
            maximum: int,
        ) -> int:
            try:
                converted = int(value)
            except (TypeError, ValueError):
                converted = default
            return max(minimum, min(maximum, converted))

    return SearchAppHandler


def parse_args() -> argparse.Namespace:
    """Command-line configuration for the local server."""

    parser = argparse.ArgumentParser(description="Concurrent crawler and search engine")
    parser.add_argument("--host", default="127.0.0.1", help="HTTP bind host")
    parser.add_argument("--port", type=int, default=8000, help="HTTP bind port")
    parser.add_argument(
        "--db-path",
        default="crawler.sqlite3",
        help="SQLite database file path",
    )
    parser.add_argument(
        "--queue-size",
        type=int,
        default=128,
        help="Maximum bounded crawl frontier size",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=8,
        help="Number of async crawl workers",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=8,
        help="Maximum simultaneous HTTP fetches",
    )
    return parser.parse_args()


def main() -> None:
    """Application entry point."""

    args = parse_args()
    root_dir = Path(__file__).resolve().parent
    database = CrawlDatabase(root_dir / args.db_path)
    database.initialize()

    crawler = AsyncCrawler(
        database=database,
        config=CrawlerConfig(
            max_concurrent_requests=args.concurrency,
            worker_count=args.workers,
            queue_size=args.queue_size,
        ),
    )
    crawler.start()

    context = AppContext(
        database=database,
        crawler=crawler,
        searcher=SearchEngine(database),
        root_dir=root_dir,
    )
    server = ThreadingHTTPServer((args.host, args.port), build_handler(context))
    print(f"Serving Google in a Day on http://{args.host}:{args.port}")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        crawler.stop()
        database.close()


if __name__ == "__main__":
    main()

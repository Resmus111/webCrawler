# Google In A Day

This project is a localhost-runnable concurrent web crawler and real-time search engine built with Python standard-library-first components. It supports bounded BFS crawling, persistent resumable state in SQLite, live search over an inverted index, and a lightweight web dashboard for indexing, searching, and observing crawler health.

The system is designed around two core capabilities:
- `index(origin, k)`: crawl outward from a seed URL up to depth `k` without revisiting the same page twice
- `search(query)`: return relevant `(relevant_url, origin_url, depth)` results while indexing is still in progress

## Architecture

- [app.py](/c:/Users/Arda/Desktop/AICeng/ödev/app.py): local HTTP server and API endpoints
- [crawler.py](/c:/Users/Arda/Desktop/AICeng/ödev/crawler.py): `asyncio` crawler, back pressure, queue refill logic, HTML parsing
- [db.py](/c:/Users/Arda/Desktop/AICeng/ödev/db.py): SQLite schema and persistence layer
- [searcher.py](/c:/Users/Arda/Desktop/AICeng/ödev/searcher.py): search API and relevance scoring
- [index.html](/c:/Users/Arda/Desktop/AICeng/ödev/index.html): local dashboard UI
- [product_prd.md](/c:/Users/Arda/Desktop/AICeng/ödev/product_prd.md): AI-oriented product requirements
- [recommenation.md](/c:/Users/Arda/Desktop/AICeng/ödev/recommenation.md): production next-step recommendations

## How It Works

The crawler runs on a dedicated background `asyncio` event loop while the web server stays responsive on the main thread. A bounded in-memory `asyncio.Queue` plus an HTTP request semaphore provide back pressure so the system does not overwhelm either the target sites or the local machine. Newly discovered URLs are persisted to SQLite first, then scheduled into the in-memory frontier as capacity becomes available.

Search reads from the SQLite inverted index while the crawler writes to it. SQLite is opened with WAL mode enabled, allowing concurrent readers and writers so that search requests can reflect newly indexed pages during active crawling.

## Persistence Model

SQLite is used as the local persistence layer and allows the crawl to resume after interruption.

Key tables:
- `visited_urls`: tracks completed, skipped, or failed URLs to prevent duplicate crawling
- `crawl_queue`: stores the persistent frontier and crawl status
- `pages`: stores raw extracted page text and metadata
- `inverted_index`: stores `(term, url, origin_url, depth, term_frequency)` postings for search

## Running Locally

Requirements:
- Python 3.10+

Start the app:

```bash
python app.py
```

Open the dashboard:

```text
http://127.0.0.1:8000
```

## API Endpoints

- `POST /api/index`
  Starts indexing from an origin URL up to depth `k`

Example request body:

```json
{
  "origin": "https://docs.python.org/3/",
  "k": 1
}
```

- `GET /api/search?q=python`
  Returns ranked search results from the live index

- `GET /api/metrics`
  Returns dashboard metrics such as processed URLs, queued URLs, queue depth, active requests, and throttling state

## UI Features

The local dashboard supports:
- starting a crawl by entering `origin` and `k`
- searching the live index
- watching indexing progress
- checking queue depth and concurrency
- seeing back pressure / throttling status in real time

## Relevance Assumption

The current relevance function is intentionally simple and isolated in [searcher.py](/c:/Users/Arda/Desktop/AICeng/ödev/searcher.py). It primarily scores results based on term frequency and exact query-term matches so it can be easily replaced later with a stronger heuristic.

## Design Choices

- Standard-library-first implementation:
  `urllib.request`, `html.parser`, `asyncio`, `sqlite3`, and `http.server`
- Back pressure:
  bounded queue and request semaphore
- Resumability:
  persistent queue and visited set in SQLite
- Live search during indexing:
  concurrent reads and writes through SQLite WAL mode

## Constraints and Assumptions

- Single-machine design only; no distributed coordination
- HTML-first crawling; no JavaScript rendering
- No `Scrapy`, `BeautifulSoup`, or `requests`
- Politeness is basic; production-grade domain-specific throttling is not yet implemented

## Notes For Submission

- `crawler.sqlite3` is a runtime artifact and should not be committed to GitHub
- the repository should include code, documentation, and configuration, not the full crawl database
- if a sample database is needed for demonstration, generate a much smaller crawl locally

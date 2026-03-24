# Product PRD

## Title

Google In A Day: Concurrent Web Crawler and Real-Time Search Engine

## Objective

Build a localhost-runnable web crawler and search engine that can:
- crawl from a given origin URL up to depth `k`
- avoid crawling the same URL twice
- persist crawl state locally so work can resume after interruption
- support searching while indexing is still active
- expose simple observability for progress, queue depth, and throttling

The solution should prefer Python language-native functionality over high-level third-party crawling frameworks.

## Primary Users

- evaluator or instructor running the project on localhost
- developer using AI tooling to generate or extend the project

## Functional Requirements

### 1. Indexing

The system must expose an indexing capability:

```text
index(origin, k)
```

Behavior:
- start from `origin`
- crawl outward breadth-first
- stop at depth `k`
- never crawl the same page twice
- store each discovered URL with its `origin_url` and `depth`
- persist progress continuously

### 2. Search

The system must expose a search capability:

```text
search(query)
```

Behavior:
- accept a text query
- return relevant results as triples:
  `(relevant_url, origin_url, depth)`
- use a clearly isolated relevance heuristic
- reflect newly indexed pages while crawling is in progress

### 3. System State Visibility

The system must make it easy to:
- initiate indexing
- perform searches
- observe crawler progress
- inspect queue depth
- inspect active request count
- inspect back pressure / throttling status

## Non-Functional Requirements

- run entirely on localhost
- single-machine architecture
- scale to large crawls on one machine
- resilient to expected network failures
- bounded memory pressure
- resumable after interruption
- clear, typed, maintainable code

## Technical Constraints

- prefer Python standard library functionality
- do not use full-featured crawler libraries for the core work
- local database only
- UI may be simple web UI or CLI

## Proposed Architecture

### Crawler

- use `asyncio` workers running on a background event loop
- use a bounded `asyncio.Queue` as the in-memory frontier
- use an `asyncio.Semaphore` to cap concurrent HTTP fetches
- use `urllib.request` for HTTP
- use `html.parser` for extracting visible text and links

### Persistence

Use SQLite as the local database with WAL mode enabled.

Required stored entities:
- visited URL state
- persistent crawl frontier
- extracted page content
- inverted index postings

### Search

- search reads from the SQLite inverted index
- writes happen concurrently from the crawler
- relevance scoring must be implemented as a standalone function so it can be replaced later

### UI

Provide a minimal localhost web interface that includes:
- crawl form with `origin` and `k`
- search form
- metrics dashboard for progress and throttling

## Data Model

Minimum expected tables:
- `visited_urls(url, origin_url, depth, status, http_status, error, visited_at)`
- `crawl_queue(url, origin_url, depth, max_depth, parent_url, status, enqueued_at, updated_at)`
- `pages(url, origin_url, depth, title, content, crawled_at)`
- `inverted_index(term, url, origin_url, depth, term_frequency)`

## Relevance Strategy

Baseline relevance may use:
- term frequency
- exact term match bonus
- depth-based penalty

This must remain simple and transparent for debugging and manual verification.

## API Expectations

Suggested endpoints:
- `POST /api/index`
- `GET /api/search?q=...`
- `GET /api/metrics`

## Back Pressure Requirements

The system must manage load explicitly:
- cap in-memory frontier depth
- cap concurrent HTTP requests
- keep discovered-but-not-yet-scheduled work persisted in SQLite
- expose throttling state through the UI or API

## Failure Handling

The crawler must:
- tolerate HTTP and DNS failures
- skip bad URLs without crashing workers
- always acknowledge finished queue tasks
- continue making forward progress under partial failure

## Resumability

If the process stops unexpectedly:
- previously visited URLs must remain recorded
- unfinished frontier work must remain in SQLite
- interrupted `processing` tasks should be restored to runnable state on restart

## Acceptance Criteria

The project is acceptable if:
- indexing works from a seed URL to depth `k`
- no page is crawled twice
- search returns relevant results
- search can be used during active indexing
- metrics show progress and queue state
- the crawler does not deadlock when queue pressure is high
- the system can restart without losing crawl state

## Deliverables

Repository must include:
- localhost-runnable code
- `README.md`
- `product_prd.md`
- production recommendation document
- GitHub-ready project structure

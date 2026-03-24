from __future__ import annotations

import sqlite3
from pathlib import Path


DATABASE_PATH = Path(__file__).resolve().parent / "crawler.sqlite3"


def main() -> None:
    """Prompt for a keyword and print up to three matching inverted-index rows."""

    if not DATABASE_PATH.exists():
        raise SystemExit(f"Database not found: {DATABASE_PATH}")

    keyword = input("Keyword: ").strip().lower()
    if not keyword:
        raise SystemExit("Please enter a non-empty keyword.")

    connection = sqlite3.connect(DATABASE_PATH)
    try:
        rows = connection.execute(
            """
            SELECT term, url, origin_url, depth, term_frequency
            FROM inverted_index
            WHERE term = ?
            ORDER BY term_frequency DESC, depth ASC, url ASC
            LIMIT 3
            """,
            (keyword,),
        ).fetchall()
    finally:
        connection.close()

    if not rows:
        print(f"No entries found for: {keyword}")
        return

    for term, url, origin_url, depth, frequency in rows:
        print(f"{term} {url} {origin_url} {depth} {frequency}")


if __name__ == "__main__":
    main()

"""Run with python -m scripts.benchmark_dashboard data/trades.db (requires httpx).

Copy SQLite before initializing the app. ASGITransport skips lifespan, so neither
the scheduler nor the account stream runs. Cold means an empty in-process read
model, not a cold OS page cache. Each group issues its requests concurrently.
"""
import argparse
import asyncio
import hashlib
import json
import sqlite3
import statistics
import sys
import tempfile
import time
from contextlib import closing
from datetime import datetime, timezone, tzinfo
from pathlib import Path
from unittest.mock import patch

import httpx

from app.api import balance_api
from app.core.application_context import ApplicationContext
from app.core.read_model import get_read_model
from app.database import Database
from app.main import app
from app.repositories import trade_aggregates_query, trade_read_repository
from app.services import balance_service, positions_service

DASHBOARD = ("status", "summary", "trades?limit=11&offset=0", "trades-aggregates", "daily-stats")
MONITOR = ("balance-history?time_range=1d", "open-positions")
MIXED = (*DASHBOARD, "funding-summary", "monthly-progress", *MONITOR)


async def benchmark(load: bool = False) -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://benchmark/api/",
        headers={"Accept-Encoding": "gzip"},
    ) as client:
        if load:
            import resource

            # Prime each endpoint separately so cold bursts start with a populated SQLite snapshot.
            expected = {}
            for path in MIXED:
                response = (await client.get(path)).raise_for_status()
                expected[path] = response.content, response.headers.get("x-total-count")
                digest = hashlib.sha256(json.dumps(response.json(), sort_keys=True).encode()).hexdigest()
                print(path, digest, response.headers.get("x-total-count"), flush=True)

            print("mode clients requests p50_ms p95_ms req_per_sec cpu_ms_per_request peak_rss_mib")
            for cold, clients in ((True, 1), (False, 1), (True, 2), (False, 2)):
                burst = MIXED * clients
                elapsed = []
                cpu_ns = 0
                for _ in range(25):
                    if cold:
                        get_read_model().invalidate()
                    start_cpu = time.process_time_ns()
                    start = time.perf_counter_ns()
                    responses = await asyncio.gather(*(client.get(path) for path in burst))
                    elapsed.append((time.perf_counter_ns() - start) / 1e6)
                    cpu_ns += time.process_time_ns() - start_cpu
                    for path, response in zip(burst, responses, strict=True):
                        response.raise_for_status()
                        if (response.content, response.headers.get("x-total-count")) != expected[path]:
                            raise ValueError(f"Response changed during benchmark: {path}")
                    # Keep the shared host responsive. Exclude this pause from throughput.
                    await asyncio.sleep(0.05)
                count = len(burst) * len(elapsed)
                peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
                peak_mib = peak / (1024**2 if sys.platform == "darwin" else 1024)
                print(
                    "cold" if cold else "warm", clients, count, f"{statistics.median(elapsed):.3f}",
                    f"{sorted(elapsed)[23]:.3f}", f"{count * 1000 / sum(elapsed):.2f}",
                    f"{cpu_ns / count / 1e6:.3f}", f"{peak_mib:.2f}", flush=True,
                )
            return

        cases = {
            path: (path,) for path in (
                *MIXED, "trades?limit=11&offset=11", "trades", "balance-history?time_range=1y",
                "trades-aggregates?window=7d", "trades-aggregates?window=30d"
            )
        }
        cases.update(dashboard=DASHBOARD, monitor=MONITOR)
        print("case mode p50_ms p95_ms json_hash")
        for label, paths in cases.items():
            initial = [response.raise_for_status() for response in await asyncio.gather(*(client.get(p) for p in paths))]
            digest = "-"
            modes = ["cold", "warm"]
            if len(paths) == 1:
                digest = hashlib.sha256(json.dumps(initial[0].json(), sort_keys=True).encode()).hexdigest()[:12]
                if "etag" in initial[0].headers:
                    modes.append("revalidate")
            for mode in modes:
                headers = {"If-None-Match": initial[0].headers["etag"]} if mode == "revalidate" else {}
                samples = []
                for _ in range(25):
                    if mode == "cold":
                        get_read_model().invalidate()
                    start = time.perf_counter_ns()
                    responses = await asyncio.gather(*(client.get(p, headers=headers) for p in paths))
                    samples.append((time.perf_counter_ns() - start) / 1e6)
                    for response in responses:
                        assert response.status_code == (304 if headers else 200), response.status_code
                    if len(paths) == 1 and not headers:
                        assert responses[0].content == initial[0].content
                        assert responses[0].headers.get("x-total-count") == initial[0].headers.get("x-total-count")
                print(label, mode, f"{statistics.median(samples):.3f}", f"{sorted(samples)[23]:.3f}", digest, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--as-of", type=datetime.fromisoformat, help="ISO 8601 instant with UTC offset")
    parser.add_argument("--load", action="store_true", help="Measure mixed API bursts, CPU and peak RSS on Linux/macOS")
    args = parser.parse_args()
    instant = args.as_of or datetime.now(timezone.utc)
    if instant.tzinfo is None:
        parser.error("--as-of requires a UTC offset")

    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return instant.astimezone(tz) if tz else instant.astimezone().replace(tzinfo=None)

    with tempfile.TemporaryDirectory() as directory:
        copy = Path(directory) / "snapshot.db"
        with closing(sqlite3.connect(args.database.resolve().as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(copy)) as dest:
                source.backup(dest, pages=512)
        app.state.context = ApplicationContext(Database(str(copy)))
        with (
            patch.object(balance_api, "datetime", Clock, create=True),
            patch.object(balance_service, "datetime", Clock),
            patch.object(positions_service, "datetime", Clock),
            patch.object(trade_aggregates_query, "datetime", Clock),
            patch.object(trade_read_repository, "datetime", Clock),
        ):
            asyncio.run(benchmark(load=args.load))

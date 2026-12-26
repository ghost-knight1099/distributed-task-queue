"""Closed-loop workload. Run from the project root against the local API."""
import argparse
import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from check import submit, wait


def run_one(index):
    start = time.perf_counter()
    item = {"index": index, "ok": False}
    try:
        item["id"] = submit("WORD_COUNT", {"text": f"queue benchmark {index}"})
        row = wait(item["id"])
        item["ok"] = (row["status"] == "SUCCESS" and row["attempts"] == 1
                      and row["result"] == {"words": 3})
    except Exception as error:
        item["error"] = type(error).__name__
    item["ms"] = round(1000 * (time.perf_counter() - start), 3)
    return item


def measure(count, clients):
    started = datetime.now(timezone.utc).isoformat()
    with ThreadPoolExecutor(clients) as pool:
        start = time.perf_counter()
        rows = list(pool.map(run_one, range(count)))
        elapsed = time.perf_counter() - start
    times = sorted(r["ms"] for r in rows if r["ok"])
    def percentile(p):
        return times[math.ceil(len(times)*p)-1] if times else None
    summary = dict(started=started, tasks=count, clients=clients, seconds=round(elapsed,3),
                   successes=len(times), failure_percent=100*(count-len(times))/count,
                   tasks_per_second=round(len(times)/elapsed,2),
                   p50_ms=percentile(.5), p95_ms=percentile(.95))
    print(json.dumps(summary), flush=True)
    path = Path("docs/results")
    path.mkdir(parents=True, exist_ok=True)
    (path / f"run-{count}-{time.time_ns()}.json").write_text(
        json.dumps(dict(summary=summary, samples=rows), indent=2))
    return len(times) == count


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--counts", nargs="+", type=int, default=[100,1000])
    args = parser.parse_args()
    for count in args.counts:
        if not measure(count, args.clients):
            raise SystemExit("Workload checks failed")


"""Multi-process async load test script supporting GET, POST, and BULK POST."""

import argparse
import asyncio
import math
import statistics
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import aiohttp
import orjson


async def send_request(
    session: aiohttp.ClientSession,
    semaphore: asyncio.Semaphore,
    request_index: int,
    base_url: str,
    mode: str,
    run_id: int,
    batch_size: int,
    total_users: int,
) -> dict:
    """Send a single GET /users, POST /users, or POST /users/bulk request."""
    base = base_url.rstrip("/")
    url = f"{base}/users"
    payload = None
    headers = {"Accept": "application/json"}
    method = "GET"

    if mode == "post":
        method = "POST"
        headers["Content-Type"] = "application/json"
        payload = orjson.dumps(
            {
                "name": f"Load User {request_index}",
                "email": f"load_user_{run_id}_{request_index}@example.com",
            }
        )
    elif mode == "bulk":
        method = "POST"
        url = f"{base}/users/bulk"
        headers["Content-Type"] = "application/json"
        start_user = (request_index - 1) * batch_size + 1
        end_user = min(request_index * batch_size, total_users)
        payload = orjson.dumps(
            {
                "users": [
                    {
                        "name": f"Bulk User {u}",
                        "email": f"load_user_{run_id}_{u}@example.com",
                    }
                    for u in range(start_user, end_user + 1)
                ]
            }
        )

    async with semaphore:
        start = time.perf_counter()
        try:
            async with session.request(method, url, data=payload, headers=headers) as resp:
                await resp.read()
                elapsed_ms = (time.perf_counter() - start) * 1000
                return {
                    "user": request_index,
                    "status": resp.status,
                    "ok": 200 <= resp.status < 300,
                    "latency_ms": elapsed_ms,
                    "error": None,
                }
        except Exception as exc:
            elapsed_ms = (time.perf_counter() - start) * 1000
            return {
                "user": request_index,
                "status": None,
                "ok": False,
                "latency_ms": elapsed_ms,
                "error": f"{type(exc).__name__}: {exc}",
            }


async def _worker_async(
    start_idx: int,
    count: int,
    concurrency: int,
    base_url: str,
    mode: str,
    run_id: int,
    batch_size: int,
    total_users: int,
) -> list[dict]:
    if count <= 0:
        return []
    effective_conc = min(count, concurrency)
    semaphore = asyncio.Semaphore(effective_conc)
    connector = aiohttp.TCPConnector(limit=effective_conc, limit_per_host=effective_conc)
    timeout = aiohttp.ClientTimeout(total=60)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        tasks = [
            asyncio.create_task(
                send_request(session, semaphore, idx, base_url, mode, run_id, batch_size, total_users)
            )
            for idx in range(start_idx, start_idx + count)
        ]
        return await asyncio.gather(*tasks)


def _run_client_worker(args: tuple[int, int, int, str, str, int, int, int]) -> list[dict]:
    start_idx, count, concurrency, base_url, mode, run_id, batch_size, total_users = args
    return asyncio.run(
        _worker_async(start_idx, count, concurrency, base_url, mode, run_id, batch_size, total_users)
    )


async def wait_for_queue_drain(base_url: str, timeout_s: float = 60.0) -> dict | None:
    """Poll /health until queued_writes reaches 0 after a POST burst."""
    deadline = time.perf_counter() + timeout_s
    health_url = f"{base_url.rstrip('/')}/health"
    last_data = None
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
        while time.perf_counter() < deadline:
            try:
                async with session.get(health_url) as resp:
                    if resp.status == 200:
                        last_data = orjson.loads(await resp.read())
                        if last_data.get("queued_writes", 0) == 0:
                            return last_data
            except Exception:
                pass
            await asyncio.sleep(0.05)
    return last_data


def percentile(sorted_values: list[float], pct: float) -> float:
    """Compute percentile from an already sorted list of latencies."""
    if not sorted_values:
        return 0.0
    idx = min(int(len(sorted_values) * pct), len(sorted_values) - 1)
    return sorted_values[idx]


def run_load_test(
    base_url: str,
    users: int,
    concurrency: int,
    client_workers: int,
    mode: str,
    batch_size: int,
    verbose: bool,
    wait_drain: bool,
) -> None:
    """Execute multi-process async load test and print latency, throughput, and drain stats."""
    run_id = int(time.time())
    total_requests = math.ceil(users / batch_size) if mode == "bulk" else users
    workers = max(1, min(client_workers, total_requests))
    effective_concurrency = min(total_requests, concurrency)
    per_worker_conc = max(1, effective_concurrency // workers)

    endpoint_label = "/users/bulk" if mode == "bulk" else "/users"
    print(
        f"Starting {mode.upper()} {endpoint_label} load test: "
        f"users={users}, requests={total_requests}, concurrency={effective_concurrency}, "
        f"client_workers={workers}, url={base_url}\n"
    )

    base_count, remainder = divmod(total_requests, workers)
    jobs = []
    cursor = 1
    for w in range(workers):
        cnt = base_count + (1 if w < remainder else 0)
        jobs.append((cursor, cnt, per_worker_conc, base_url, mode, run_id, batch_size, users))
        cursor += cnt

    suite_start = time.perf_counter()
    if workers == 1:
        results = _run_client_worker(jobs[0])
    else:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            chunks = list(pool.map(_run_client_worker, jobs))
        results = [item for chunk in chunks for item in chunk]
    total_time_s = time.perf_counter() - suite_start

    drain_info = None
    drain_time_s = 0.0
    if mode in ("post", "bulk") and wait_drain:
        drain_start = time.perf_counter()
        drain_info = asyncio.run(wait_for_queue_drain(base_url))
        drain_time_s = time.perf_counter() - drain_start

    results.sort(key=lambda item: item["user"])

    if verbose or total_requests <= 50:
        for item in results:
            status_text = item["status"] if item["status"] is not None else "ERR"
            state = "OK" if item["ok"] else f"FAIL ({item['error']})"
            print(f"Req  {item['user']:05d} -> Status: {status_text} | Time: {item['latency_ms']:.2f} ms | {state}")

    latencies = sorted(item["latency_ms"] for item in results)
    status_counts = Counter(item["status"] if item["status"] is not None else "ERR" for item in results)
    passed = sum(1 for item in results if item["ok"])
    failed = total_requests - passed
    rps = total_requests / total_time_s if total_time_s > 0 else 0
    users_per_sec = users / total_time_s if total_time_s > 0 else 0

    print("\n--- Summary ---")
    print(f"Mode           : {mode.upper()} {endpoint_label}")
    print(f"Total Users    : {users}")
    print(f"Total Requests : {total_requests}")
    print(f"Concurrency    : {effective_concurrency}")
    print(f"Client Workers : {workers}")
    print(f"Passed         : {passed}")
    print(f"Failed         : {failed}")
    print(f"Status Codes   : {dict(status_counts)}")
    print(f"Total Duration : {total_time_s:.3f} s")
    print(f"Throughput     : {rps:.2f} req/s ({users_per_sec:.2f} users/s)")
    print(f"Min Latency    : {latencies[0]:.2f} ms")
    print(f"Avg Latency    : {statistics.mean(latencies):.2f} ms")
    print(f"P95 Latency    : {percentile(latencies, 0.95):.2f} ms")
    print(f"Max Latency    : {latencies[-1]:.2f} ms")

    if failed > 0:
        first_error = next((item["error"] for item in results if not item["ok"]), None)
        print(f"Sample Error   : {first_error}")

    if drain_info is not None:
        print(
            f"DB Queue Drain : {drain_time_s:.3f} s | "
            f"queued_writes={drain_info.get('queued_writes')} | "
            f"total_users_in_db={drain_info.get('total_users_in_db')}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-process async load test for FastAPI.")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Base URL of FastAPI server")
    parser.add_argument("--users", type=int, default=20, help="Total users to fetch or create")
    parser.add_argument("--concurrency", type=int, default=500, help="Max simultaneous in-flight connections")
    parser.add_argument("--batch-size", type=int, default=500, help="Users per request when --mode bulk (max 1000)")
    parser.add_argument(
        "--client-workers",
        type=int,
        default=1,
        help="Client processes for load generation (default: 1)",
    )
    parser.add_argument("--mode", choices=["get", "post", "bulk"], default="get", help="Endpoint to test")
    parser.add_argument("--verbose", action="store_true", help="Print every individual request line")
    parser.add_argument("--no-wait-drain", action="store_true", help="Skip waiting for Redis queue drain after POST")
    args = parser.parse_args()

    run_load_test(
        args.url,
        args.users,
        args.concurrency,
        args.client_workers,
        args.mode,
        args.batch_size,
        args.verbose,
        not args.no_wait_drain,
    )


if __name__ == "__main__":
    main()

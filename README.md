# systemdesign-on-2-api-

High-concurrency FastAPI + Async PostgreSQL (`asyncpg`) + Redis Cache/Write-Queue + Nginx stack.

## Project Structure

```text
fastapi_practice/
├── app/
│   ├── __init__.py
│   ├── main.py          # Async FastAPI endpoints (GET /users, POST /users, POST /users/bulk, GET /health)
│   ├── database.py      # Async SQLAlchemy + asyncpg engine and session factory
│   ├── models.py        # SQLAlchemy User table
│   ├── schemas.py       # Fast Pydantic models + regex email validation
│   ├── cache.py         # Redis cache, micro-batched RPUSH, atomic Lua batch pop
│   └── worker.py        # Batch PostgreSQL writer (500 rows/batch, ON CONFLICT DO NOTHING)
├── Dockerfile
├── docker-compose.yml   # Linux production stack: Nginx + 2x API (uvloop) + Worker + Redis 7 + Postgres 16
├── nginx.conf           # Edge micro-cache for GET /users + load balancer
├── k6_test.js           # k6 benchmark script for 10,000+ requests on Linux/cloud
├── load_test.py         # Python async load test script
├── .env
├── requirements.txt
└── README.md
```

## Run on Linux / Docker (Recommended for Max Scale)

```bash
cd fastapi_practice
docker compose up -d --build
```

Run 10,000-request benchmarks with `k6`:
```bash
k6 run -e MODE=get -e VUS=500 -e ITERATIONS=10000 k6_test.js
k6 run -e MODE=post -e VUS=500 -e ITERATIONS=10000 k6_test.js
k6 run -e MODE=bulk -e BATCH_SIZE=1000 -e VUS=10 -e ITERATIONS=10 k6_test.js
```

## Run Locally on Windows

1. Start Redis (`redis-server.exe`)
2. Start FastAPI:
   ```powershell
   python -m uvicorn app.main:app --workers 4 --no-access-log
   ```
3. Run load tests:
   ```powershell
   python load_test.py --mode get --users 10000 --concurrency 500
   python load_test.py --mode post --users 10000 --concurrency 500
   python load_test.py --mode bulk --users 10000 --batch-size 1000 --concurrency 10
   ```

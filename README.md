# Distributed Rate Limiter

A distributed API rate limiter built with **FastAPI** and **Valkey Cluster**. It ensures that a user cannot exceed a global request limit (e.g., 100 requests per 60 seconds), no matter which backend server handles their requests.

---

## How It Is Structured

When you start the project with Docker, it spins up **9 containers**:
- **3 App Servers** (`app`, `app-2`, `app-3` on `localhost:8000`–`8002`): Receive API requests and check limits.
- **6 Valkey Database Nodes** (`valkey-1`–`valkey-6` on `localhost:7001`–`7006`): Store shared counters across **3 primary nodes** and **3 backup replicas**. If a primary crashes, its replica automatically takes over.

---

## Quickstart (Get Running in 3 Steps)

Make sure **Docker Desktop** is open and running, and **Python 3.11+** is installed.

### Step 1: Install Python test dependencies
Open PowerShell in the project folder and run:
```powershell
py -m pip install -r requirements.txt
```

### Step 2: Start the Valkey Cluster and App Servers
```powershell
docker compose -f docker/docker-compose.yml down --volumes --remove-orphans -t 1
docker compose -f docker/docker-compose.yml up -d --build --remove-orphans
```
Wait about **10 seconds**, then check that everything started properly:
```powershell
docker compose -f docker/docker-compose.yml ps -a
```
You should see:
- `valkey-1` through `valkey-6` → **Up (healthy)**
- `app`, `app-2`, `app-3` → **Up**
- `valkey-cluster-init` → **Exited (0)** *(this helper just sets up the cluster and exits)*

### Step 3: Verify everything works
```powershell
py test_cluster.py
```
If everything is working, you will see `Topology verified` and `Shared limit verified across 3 app instances: 100 accepted, 10 rejected.`

You can also open the interactive API docs in your browser at **[http://localhost:8000/docs](http://localhost:8000/docs)**.

---

## Running Tests & Managing the Cluster

### 1. Check Cluster & Global Rate Limits (Safe)
Runs health checks, verifies key routing, and tests the 100-request shared limit across all 3 servers without stopping any containers:
```powershell
py test_cluster.py
```

### 2. Test Node Crash & Failover Recovery
Stops a primary Valkey node mid-test to verify that a replica takes over and no data is lost:
```powershell
py test_cluster.py --failover
```
*(Tip: Run a full reset afterward if you want to return nodes to their original primary/replica roles.)*

### 3. Run Unit & Feature Tests
Tests client identification (`X-API-Key` / IP), abuse bans, logging, and failure modes:
```powershell
py -m pytest test_app_features.py
```

### 4. View Live Logs & Abuse Alerts
Logs are saved to `logs/app.log`, `logs/app-2.log`, and `logs/app-3.log`:
```powershell
# Follow live logs from all 3 app containers
docker compose -f docker/docker-compose.yml logs -f app app-2 app-3

# Search log files for banned/abusive clients
Select-String -Path logs/*.log -Pattern "ABUSE_DETECTED"
```

### 5. Stop or Reset Everything
```powershell
# Stop containers (keeps saved cluster data)
docker compose -f docker/docker-compose.yml down -t 1

# Full reset: delete all containers and data, then start fresh
docker compose -f docker/docker-compose.yml down --volumes --remove-orphans -t 1
docker compose -f docker/docker-compose.yml up -d --build --remove-orphans
```

---

## Standalone Topology and Experiments

The repository includes a separate one-node profile for repeatable comparisons:

```powershell
# Stop the cluster first because both profiles use host ports 8000-8002.
docker compose -f docker/docker-compose.yml down -t 1

# Start one Valkey node and the same three application instances.
docker compose -f docker/docker-compose.standalone.yml up -d --build
docker compose -f docker/docker-compose.standalone.yml ps -a
```

The standalone Valkey endpoint is exposed at `localhost:6390`. Applications still use
`valkey-standalone:6379` inside Docker and remain available at ports 8000-8002.

Return to the cluster profile:

```powershell
docker compose -f docker/docker-compose.standalone.yml down -t 1
docker compose -f docker/docker-compose.yml up -d
```

### Unified benchmark harness

Run all five required experiments:

```powershell
py benchmarks/run_experiments.py
```

Quick defaults use 200 simultaneous requests for the concurrency comparison, 30
overload/partition requests, 25 and 75 requests per second, and 20 and 60 unique
clients for scaling. Select one experiment with:

```powershell
py benchmarks/run_experiments.py --experiment concurrency
py benchmarks/run_experiments.py --experiment replication
py benchmarks/run_experiments.py --experiment slow
py benchmarks/run_experiments.py --experiment partition
py benchmarks/run_experiments.py --experiment scaling
```

Useful workload overrides:

```powershell
py benchmarks/run_experiments.py `
  --experiment concurrency `
  --requests 500 `
  --concurrency 500

py benchmarks/run_experiments.py `
  --experiment scaling `
  --scaling-rps 25,100,250 `
  --scaling-clients 20,100,500
```

The harness writes a timestamped directory under `benchmarks/results/` containing:

- `results.csv` — one tabular row per topology/scenario/sample.
- `results.json` — the same rows plus the active benchmark configuration.

Both files include throughput, request latency mean/p50/p95/p99/max, HTTP and transport
errors, degraded fail-open responses, expected/actual accepted counts, incorrect
admissions, state preservation, and recovery time.

The slow experiment injects command delay with Valkey `CLIENT PAUSE` and temporarily
recreates the applications in `FAILURE_MODE=closed` and `FAILURE_MODE=open`. The
partition and replication experiments stop or disconnect real Valkey containers.
Cleanup is performed in `finally` blocks, and the harness restores the cluster topology
at the end.

To keep a custom output directory:

```powershell
py benchmarks/run_experiments.py `
  --experiment all `
  --output benchmarks/results/my-run
```

---

## Key Features

### Rate Limiting & Abuse Bans
- **Normal Rate Limit (`HTTP 429`):** Once a client hits the request limit, extra requests are rejected with `429 Too Many Requests`.
- **Automatic Abuse Ban (`HTTP 403`):** Every rejected request counts toward an abuse score. If a client gets blocked **10 times within 60 seconds** (`ABUSE_THRESHOLD=10`, `ABUSE_WINDOW=60`), the system logs `ABUSE_DETECTED` (hashing their API key for privacy) and bans them with `403 Forbidden` for 60 seconds.

### What Happens If Valkey Goes Down (`FAILURE_MODE`)
Valkey operations run in a background thread pool with a 2-second timeout so slow database calls never freeze the server. You can choose how the app reacts if Valkey becomes unreachable:
- **`closed` (Default):** Rejects all requests with `HTTP 503` until Valkey recovers (strict security).
- **`open`:** Lets requests through with `HTTP 200` and an `X-RateLimit-Degraded: fail-open` header (prioritizes uptime over strict limits).

*(To switch to `open`, change `FAILURE_MODE` under `x-app-environment` in `docker/docker-compose.yml` and run `docker compose -f docker/docker-compose.yml up -d --build --force-recreate app app-2 app-3`.)*

### How Data Is Grouped in the Cluster (Hash Tags)
Valkey splits data into **16,384 hash slots** across the 3 primary nodes. Every key for a user uses curly braces around their ID (`{client_id}`):
- `rate:{client_id}:sliding` — Sliding-window counter
- `rate:{client_id}:fixed` — Fixed-window counter
- `rate:{client_id}:naive` — Non-atomic counter (used for concurrency comparisons)
- `rate:{client_id}:abuse` & `rate:{client_id}:banned` — Abuse counter and temporary ban flag

Because Valkey only hashes the text inside `{...}`, all keys belonging to the same user are guaranteed to live on the **same primary node**, while different users are spread evenly across the cluster.

---

## Reference: Ports, Variables & CLI Inspection

### Exposed Ports
| Service | Address |
| :--- | :--- |
| App Servers (`app`, `app-2`, `app-3`) | `http://localhost:8000`, `8001`, `8002` |
| Valkey Primaries (`valkey-1`–`valkey-3`) | `localhost:7001`, `7002`, `7003` |
| Valkey Replicas (`valkey-4`–`valkey-6`) | `localhost:7004`, `7005`, `7006` |

### Environment Variables
| Variable | Default (Docker Cluster) | Standalone Dev Example |
| :--- | :--- | :--- |
| `VALKEY_MODE` | `cluster` | `standalone` |
| `VALKEY_CLUSTER_NODES` | `valkey-1:6379,...,valkey-6:6379` | *(not used)* |
| `VALKEY_HOST` / `VALKEY_PORT` | *(not used)* | `localhost` / `6379` |
| `FAILURE_MODE` | `closed` | `closed` or `open` |
| `LOG_LEVEL` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |
| `VALKEY_CONNECT_TIMEOUT` | `2` (seconds) | `2` |
| `VALKEY_SOCKET_TIMEOUT` | `2` (seconds) | `2` |

### Manual Valkey Cluster Inspection
```powershell
# Check overall cluster health (should say cluster_state:ok and cluster_slots_assigned:16384)
docker compose -f docker/docker-compose.yml exec valkey-1 valkey-cli cluster info

# See which nodes are primaries (master) and which are replicas (slave)
docker compose -f docker/docker-compose.yml exec valkey-1 valkey-cli cluster nodes

# Check which hash slot a specific key belongs to
docker compose -f docker/docker-compose.yml exec valkey-1 valkey-cli cluster keyslot rate:client:A
```
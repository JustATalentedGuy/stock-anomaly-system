# STAXMON — Stock Tick Anomaly Detection System

Real-time distributed stock market anomaly detector using Kafka, Spark Structured Streaming, Cassandra, FastAPI, and Grafana.

## Architecture
```
Producer (GBM) → Kafka → Spark Streaming → Cassandra → FastAPI → UI + Grafana
```

## Prerequisites

Every teammate needs only these two things installed:

| Tool | Minimum version | Install |
|---|---|---|
| Docker Desktop | 24+ | https://www.docker.com/products/docker-desktop |
| Docker Compose | v2+ | Bundled with Docker Desktop |

No Python, Java, Spark, or Cassandra installation needed — everything runs in containers.

### Docker Desktop Resource Requirements

Cassandra runs 3 nodes and needs adequate resources. Before starting:

1. Open Docker Desktop → Settings → Resources
2. Set **Memory** to at least **6 GB** (8 GB recommended)
3. Set **CPUs** to at least **4**
4. Click **Apply & Restart**

> On Linux, Docker uses host resources directly — no settings change needed.

## Quickstart
```bash
# 1. Clone the repository
git clone https://github.com/YOUR_USERNAME/stock-anomaly-system.git
cd stock-anomaly-system

# 2. Start everything
docker compose up --build -d

# 3. Watch Cassandra initialise (takes 90-120 seconds on first boot)
docker compose logs -f cassandra-init
# Wait until you see: "Schema applied successfully" then press Ctrl+C

# 4. Verify all services are running
docker compose ps
```

## Access Points

| Service | URL | Credentials |
|---|---|---|
| STAXMON Dashboard | http://localhost:3000 | None |
| FastAPI (REST + docs) | http://localhost:8000/docs | None |
| Grafana | http://localhost:3001 | admin / staxmon |
| Cassandra CQL | localhost:9042 | None |

## First-time Grafana Setup

The datasource is auto-provisioned. After opening Grafana:

1. Go to **Connections → Data sources** — you should see **StockAPI** already registered
2. Go to **Dashboards** — you should see **Stock Tick Anomaly Monitor**
3. If either is missing, run: `docker compose restart grafana`

Data appears in panels approximately **2-3 minutes** after the stack starts (Spark needs one full 2-minute window to compute before writing to Cassandra).

## Stopping the System
```bash
# Stop but keep data
docker compose down

# Stop and delete all data (full reset)
docker compose down -v
```

## Useful Commands
```bash
# View logs for a specific service
docker compose logs -f spark
docker compose logs -f producer
docker compose logs -f api

# Check Cassandra has data
docker exec -it cassandra-node1 cqlsh -e \
  "SELECT symbol, timestamp, price, market_state FROM stock_data.stock_ticks LIMIT 10;"

# Check alerts exist
docker exec -it cassandra-node1 cqlsh -e \
  "SELECT * FROM stock_data.stock_alerts LIMIT 10;"

# Restart a single service
docker compose restart spark

# Rebuild and restart after code changes
docker compose up --build -d <service-name>
```

## Project Structure
```
stock-anomaly-system/
├── docker-compose.yml
├── producer/
│   ├── producer.py        # GBM tick generator + regime machine
│   └── Dockerfile
├── spark/
│   ├── streaming_job.py   # Spark Structured Streaming job
│   └── Dockerfile
├── cassandra/
│   └── schema.cql         # Keyspace + table definitions
├── api/
│   ├── main.py            # FastAPI REST endpoints
│   └── Dockerfile
├── ui/
│   ├── index.html         # STAXMON browser dashboard
│   └── Dockerfile
└── grafana/
    └── provisioning/
        ├── datasources/
        │   └── datasource.yml
        └── dashboards/
            ├── dashboard.yml
            └── stock_monitor.json
```

## Troubleshooting

**Panels show "No data" in Grafana/UI**
Spark has not completed its first 2-minute window yet. Wait 2-3 minutes.

**Cassandra keeps restarting**
Docker does not have enough memory. Increase to 6+ GB in Docker Desktop settings.

**API shows "Failed to connect to Cassandra"**
Cassandra is still booting. Run `docker compose restart api` after cassandra-init completes.

**Port already in use**
Something on your machine is using 3000, 3001, 8000, or 9042. Stop it or change the host port in docker-compose.yml (left side of the colon only, e.g. `"3002:80"`).

**Bad Gateway in Grafana datasource test**
The api container is not running. Check: `docker compose ps api` and `docker compose logs api`.

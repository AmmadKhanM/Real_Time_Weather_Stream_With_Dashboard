# Real-Time Weather Stream

This project implements a **production-ready real-time data backend** for simulated weather sensor data using **Kafka cluster**, **Spark Structured Streaming cluster**, **PostgreSQL**, and **Docker**.

## Architecture (Microservices)
- **producer**: Python app that simulates sensor readings and publishes to Kafka topic `weather_stream`.
- **kafka cluster** (3 brokers) + **zookeeper**: Stream backbone with replication factor 3 and min in-sync replicas 2 for fault tolerance.
- **spark cluster**: Master node with 2 worker nodes running streaming aggregation job (10-second sliding window with 5-second slide) and writes to both PostgreSQL and CSV.
- **postgres**: Persists aggregated weather data in the `weather_agg` table.
- **dashboard**: Streamlit web application for real-time visualization of weather metrics.

## Key Features
- **Reliability**: Kafka 3-broker cluster with replication factor 3 prevents data loss
- **Scalability**: Spark cluster with master and 2 workers enables horizontal scaling
- **Dual Output**: Data written to both PostgreSQL (persistent storage) and CSV (file-based backup)
- **Sliding Window**: 10-second window with 5-second slide for overlapping aggregations
- **Fault Tolerance**: Min in-sync replicas of 2 ensures data durability

## Quickstart
1. Ensure Docker Desktop is running.
2. Create a `.env` from the example and adjust if needed:
   ```bash
   cp .env.example .env
   ```
3. Start services:
   ```bash
   docker compose up -d --build
   ```
4. Create the Kafka topic (if needed):
   ```bash
   bash scripts/create_topic.sh
   ```
5. Watch Spark logs:
   ```bash
   docker compose logs -f spark-submit
   ```
6. Query aggregated data from PostgreSQL:
   ```bash
   docker exec -it postgres psql -U admin -d weatherdb -c "SELECT * FROM weather_agg ORDER BY window_start DESC LIMIT 10;"
   ```
7. View CSV outputs:
   ```bash
   ls -lh data/out/
   ```
8. Access Spark Master UI:
   ```
   http://localhost:8080
   ```
9. **Access Dashboard:**
   ```
   http://localhost:8501
   ```

## Services & Ports
- **Dashboard**: `localhost:8501` - Streamlit real-time visualization
- **Kafka Brokers**: `localhost:9092`, `localhost:9093`, `localhost:9094`
- **Zookeeper**: `localhost:2181`
- **Postgres**: `localhost:5433` (user: `admin`, password: `admin`, db: `weatherdb`)
- **Spark Master UI**: `localhost:8080`
- **Spark Master**: `localhost:7077`

## Data Pipeline Flow

1. **Producer** generates simulated sensor data (sensor_id, temp, humidity, wind_speed, timestamp) every 2 seconds
2. **Kafka Cluster** (3 brokers) streams data through the `weather_stream` topic with:
   - Replication factor: 3 (all brokers have copies)
   - Partitions: 3 (load distributed across brokers)
   - Min in-sync replicas: 2 (requires 2 brokers to acknowledge writes)
3. **Spark Cluster** (1 master + 2 workers) consumes from Kafka and:
   - Parses JSON messages from all 3 brokers
   - Creates 10-second sliding windows with 5-second slide and 30-second watermark
   - Aggregates average temperature and humidity per window
   - Writes results to both PostgreSQL and CSV using foreachBatch pattern
4. **PostgreSQL** stores aggregated results in the `weather_agg` table:
   - `window_start`: Start timestamp of the 10-second window
   - `window_end`: End timestamp of the 10-second window
   - `avg_temp`: Average temperature for the window
   - `avg_humidity`: Average humidity for the window
5. **CSV files** stored in `data/out/batch_{id}/` directories for each micro-batch
6. **Streamlit Dashboard** queries PostgreSQL every 5 seconds and displays:
   - Real-time temperature and humidity trends
   - Statistical summaries (avg, min, max)
   - Combined dual-axis visualization
   - Recent data table

## Commands
- Stop & clean:
  ```bash
  docker compose down -v
  ```

## Folder Structure
```
.
├── docker-compose.yml      # Defines 10 services: zookeeper, kafka-1/2/3, postgres, producer, spark-master, spark-worker-1/2, spark-submit, dashboard
├── .env.example
├── README.md
├── .gitignore
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py         # IoT sensor simulator
├── spark/
│   ├── Dockerfile
│   ├── app.py              # Streaming job with dual sink (PostgreSQL + CSV)
│   └── submit.sh           # Submits to spark://spark-master:7077
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app.py              # Streamlit dashboard with real-time charts
├── postgres/
│   └── init.sql            # Creates weather_agg table
├── conf/
│   └── log4j2.properties
├── data/
│   └── out/                # CSV output directory (batch_0/, batch_1/, ...)
├── scripts/
│   └── create_topic.sh     # Creates topic with RF=3, partitions=3
└── tests/
    └── test_placeholder.md
```

## Architecture Diagram

```
┌─────────────┐
│  Producer   │ (Simulates IoT sensors)
└──────┬──────┘
       │
       ▼
┌─────────────────────────────────┐
│      Kafka Cluster (RF=3)       │
│  ┌────────┬────────┬────────┐   │
│  │Broker 1│Broker 2│Broker 3│   │
│  └────────┴────────┴────────┘   │
└──────────────┬──────────────────┘
               │
               ▼
┌─────────────────────────────────┐
│        Spark Cluster            │
│  ┌──────────────────────┐       │
│  │   Spark Master       │       │
│  └──────────┬───────────┘       │
│             │                   │
│  ┌──────────┴───────────┐       │
│  │                      │       │
│  ▼                      ▼       │
│ Worker-1            Worker-2    │
└────────┬─────────────────────┬──┘
         │                     │
         ▼                     ▼
   ┌──────────┐          ┌─────────┐
   │PostgreSQL│          │CSV Files│
   └─────┬────┘          └─────────┘
         │
         │ (queries every 5s)
         │
         ▼
   ┌──────────┐
   │Dashboard │ (Streamlit - port 8501)
   │  Charts  │
   └──────────┘
```

## Dashboard Features

The Streamlit dashboard provides:
- **Real-time metrics**: Total windows processed, avg/min/max temperature & humidity
- **Live charts**: Separate temperature and humidity trend lines
- **Dual-axis visualization**: Combined view with temperature (left axis) and humidity (right axis)
- **Data table**: Recent aggregated windows with sortable columns
- **Auto-refresh**: Configurable 5-second auto-refresh
- **Responsive design**: Wide layout optimized for monitoring

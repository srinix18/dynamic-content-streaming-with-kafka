````markdown
```
┌──────────────┐
│ Admin Panel  │ → Approve/Deactivate Topics
│  + MySQL DB  │
└──────┬──────┘
       │ (pending → approved → active → inactive → deleted)
       ↓
┌─────────────┐    ┌──────────┐    ┌────────────┐
│  Producer   │ →  │  Kafka   │ →  │  Consumer  │
│ (2 threads) │    │  Broker  │    │ (Dynamic)  │
└─────────────┘    └────┬─────┘    └────────────┘
                        │
                 ┌──────┴──────┐
                 │Topic Manager│ ← Broker-side service
                 │(Admin API)  │   Creates/Deletes topics
                 └─────────────┘
```

## Configuration (`config.json`)

The project uses a top-level `config.json` (project root) to configure Kafka and database connections as well as producer/consumer defaults. Important keys:

- `bootstrap_servers`: the Kafka broker address used by producers and consumers. This should point to your Kafka broker(s). Example in this repo:

  ```json
  "bootstrap_servers": "192.168.191.169:9092"
  ```

  In short: the `bootstrap_servers` value is the Kafka broker (or comma-separated list of brokers) that clients will connect to.

- Producer/consumer defaults: `default_partitions`, `default_replication_factor`, `acks`, `compression_type`, `retries`, `auto_offset_reset`, etc.

- Poll intervals: `topic_manager_poll_interval` and `topic_watcher_poll_interval` control how frequently the services check for updates.

### MySQL details

Connection details for MySQL are stored under the `mysql` object in `config.json`. Example values present in this repo:

```json
"mysql": {
  "host": "192.168.191.183",
  "port": 3306,
  "database": "kafka_stream",
  "user": "kafka_user",
  "password": "kafka_password"
}
```

This database stores topic metadata and user-topic subscriptions used by the Admin and other control-plane components. If you prefer SQLite for local development, you can substitute an SQLite connection and adjust `Admin/db_setup.py` accordingly.

## Components & Features

This project implements three main components (Admin, Broker-related tooling, Producer) plus consumers that subscribe to topics.

- Admin (folder: `Admin/`)

  - `admin_panel.py`, `UI.py`: Web/CLI admin panel to review pending topics and approve/reject them.
  - `db_setup.py`: Database initialization and schema migration helper.
  - Features:
    - Fetch pending topics from the database.
    - Approve or reject topic requests; update topic status (pending → approved → active → inactive → deleted).
    - Manage user-topic subscriptions (subscribe/unsubscribe users to topics).
    - Notify producer via the control channel (database row / notification) when a topic is approved.

- Broker (folder: `Broker/`)

  - `topic_manager.py`: Broker-side topic manager that can create/delete topics using Kafka Admin API.
  - `e2e_check.py`: End-to-end test helper — produce a test message and verify consumption to validate routing and reliability.
  - Features:
    - Central streaming pipeline (the actual Kafka broker hosts topics and partitions).
    - Topic manager uses Kafka Admin API to programmatically create topics when instructed by producer/admin flows.
    - Recommended broker setting: `auto.create.topics.enable = false` to prevent accidental topic creation by clients.

- Producer (folder: `producer/`)
  - `producer.py`, `input_listener.py`, `topic_watcher.py`
  - Features / threads:
    - Publisher Thread: Continuously reads messages from an internal queue and publishes them to Kafka topics.
    - Input Listener Thread: Receives incoming data (e.g., from external sources) and enqueues messages for publishing.
    - Topic Watcher Thread: Monitors the central database for newly APPROVED topics and uses Kafka's Admin API to create them in the Kafka broker.
    - Acts as the primary data-publishing source in the system; configurable producer settings come from `config.json`.

## Architecture (Node summary)

Node 1 – Producer (Create Topics)
The producer is a multi-threaded program consisting of three coordinated threads:

- Publisher Thread: Continuously reads messages from an internal queue and publishes them to the appropriate Kafka topic.
- Input Listener Thread: Receives incoming data and enqueues it for publishing.
- Topic Watcher Thread: Monitors the central database for newly added topics and uses Kafka’s Admin API to create them in the broker.

The producer acts as the primary data-publishing source in the system.

Node 2 – Kafka Broker

- Serves as the central streaming pipeline between producers and consumers.
- All active topics reside here.
- Ensures messages published by producers are distributed to the relevant consumers.
- Recommended: `auto.create.topics.enable = false` to prevent unintended topic creation.

Node 3 – Consumers (1…n)

- Each consumer retrieves the list of active topics from the database.
- When an active topic is created, consumers can subscribe/unsubscribe dynamically via the Kafka Consumer API.
- Consumes real-time messages published by the producer on the corresponding topics.

Node 4 – Admin & Database (MySQL / SQLite)

- The Admin module manages topic approvals.
- The Database acts as the control plane storing:
  - Pending / approved / active topic metadata
  - User-topic subscriptions
- Admin fetches all pending topics, approves or rejects them, and updates the database.
- Once a topic is approved, the producer is notified (via the DB/control channel), triggering creation of that topic in Kafka.
- Consumers simultaneously query this database to stay updated on currently active topics.

## Where to look in this repo

- `Admin/` — admin panel and DB setup helper
- `producer/` — producer threads: publisher, input listener, topic watcher
- `Broker/` — broker helpers: topic manager and e2e check

If you want, I can also:

- Add an example `config.example.json` with redacted secrets and default values.
- Add a short Quickstart section with commands to run each component locally.

```
┌──────────────┐
│ Admin Panel  │ → Approve/Deactivate Topics
│  + MySQL DB  │
└──────┬───────┘
       │ (pending → approved → active → inactive → deleted)
       ↓
┌─────────────┐    ┌──────────┐    ┌────────────┐
│  Producer   │ →  │  Kafka   │ →  │  Consumer  │
│ (2 threads) │    │  Broker  │    │ (Dynamic)  │
└─────────────┘    └────┬─────┘    └────────────┘
                        │
                 ┌──────┴──────┐
                 │Topic Manager│ ← Broker-side service
                 │(Admin API)  │   Creates/Deletes topics
                 └─────────────┘
```
````

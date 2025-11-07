```markdown
# System Architecture

This diagram shows the flow between the Admin Panel, database, topic lifecycle, Kafka broker, producers, consumers, and the broker-side Topic Manager (Admin API). The diagram is written in Mermaid so it renders on GitHub.

```mermaid
flowchart LR
  %% Admin area
  subgraph AdminPanel [Admin area]
    direction TB
    Admin[Admin Panel]
    MySQL[MySQL DB]
    Admin -->|Approve / Deactivate Topics| MySQL
  end

  %% Topic lifecycle
  subgraph Lifecycle [Topic lifecycle]
    direction LR
    pending((pending)) --> approved((approved)) --> active((active)) --> inactive((inactive)) --> deleted((deleted))
  end

  %% Core data flow
  Producer[Producer<br/>(2 threads)]
  Kafka[Kafka Broker]
  Consumer[Consumer<br/>(dynamic)]

  Producer --> Kafka --> Consumer

  %% Topic Manager and relationships
  TopicManager[Topic Manager<br/>(Broker-side service / Admin API)]
  TopicManager -->|creates / deletes topics| Kafka
  Admin -->|calls / controls| TopicManager
  MySQL -.->|stores topic state| TopicManager

  %% Visual styles
  classDef admin fill:#f8fafc,stroke:#0f172a;
  classDef db fill:#f1f5f9,stroke:#0f172a;
  classDef broker fill:#fff7ed,stroke:#92400e;
  classDef prod fill:#ecfeff,stroke:#0d9488;
  classDef cons fill:#eef2ff,stroke:#3730a3;
  classDef tm fill:#f8fafc,stroke:#374151,stroke-dasharray: 3 2;

  class Admin admin;
  class MySQL db;
  class Kafka broker;
  class Producer prod;
  class Consumer cons;
  class TopicManager tm;
```

Notes
- The lifecycle shown (pending → approved → active → inactive → deleted) is stored in MySQL and managed via the Admin Panel and Topic Manager.
- The Topic Manager is a broker-side service (exposes Admin API) that creates and deletes topics in the Kafka broker.
- Producers run with two threads and push messages to Kafka; Consumers are dynamic and subscribe to topics as needed.
```

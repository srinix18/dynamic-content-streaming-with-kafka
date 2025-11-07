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

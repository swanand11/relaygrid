# Phase 4 100K Storage Estimate

Pre-cleanup host filesystem: 441 GB total, 378 GB used, 41 GB free (91%).
After removing only dangling images and unreferenced Docker build cache:

- 441 GB total, 358 GB used, 61 GB free (86%).
- Docker image prune reclaimed 0 B because dangling layers were shared.
- `docker builder prune -f` reclaimed **20.21 GB** of build cache.
- PostgreSQL data directory: approximately 164 MB.
- Kafka data directory: approximately 11 MB.
- No volumes, containers, networks, PostgreSQL data, or Kafka data were removed.

The remaining 61 GB is sufficient for a single JSONL ledger and receipt export,
but a 15 GB safety threshold is recommended. Stop submission if free space
falls below that threshold; preserve the ledger and diagnostics.

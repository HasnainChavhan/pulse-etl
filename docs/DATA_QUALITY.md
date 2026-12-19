# Transform data contract

The event pipeline canonicalizes aliases, normalizes event types and currencies to uppercase, validates timestamps, and rejects non-finite numeric data. Naive ISO timestamps are interpreted as UTC; explicit offsets are converted to UTC. Timestamp values outside supported ranges become invalid. Transaction amounts must be finite numbers. Deduplication is a process-local, time-window cache, not an exactly-once guarantee; use a durable unique constraint and post-commit offset handling in a production ingestion service.

## Reproduce checks

```bash
python -m pip install -r requirements-test.txt
python -m pytest tests/test_transform.py -q
```

Run the full suite before deploying. Kafka and PostgreSQL integration tests and load testing are still required; do not host with default development database credentials.

CI installs the lightweight unit-test dependencies separately from orchestration dependencies. The legacy Airflow/dbt dependency set must be reconciled and service integration tested before deploying those components.

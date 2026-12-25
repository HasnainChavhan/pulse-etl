# PulseETL transform sandbox

Run the actual bounded, isolated Python transform/validation stages without a database:

```bash
pip install -r requirements-demo.txt
uvicorn app.demo_api:app --host 127.0.0.1 --port 8000
```

Open http://localhost:8000. Use fictional JSON batches only. The demo does not persist records, use Kafka, or run warehouse infrastructure. Deduplication and anomaly statistics are scoped to the submitted batch. `accepted + duplicates + rejected = received` for successfully parsed batches. The original infrastructure remains in place and still needs integration validation.

### Duplicate detection

The workspace compares normalized event IDs, users, event types and timestamps within a batch. Transactions also use the transaction ID. Page views also use the session ID and path.

For example, two purchases with different transaction IDs at the same instant count as two accepted transactions. Resending the first transaction in that batch adds one duplicate. The same timestamp written in UTC or with an equivalent offset counts as the same instant.

Docker: `docker build -f Dockerfile.demo -t pulse-etl-demo .` then `docker run --rm -p 8000:8000 pulse-etl-demo`.

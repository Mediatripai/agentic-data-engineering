# Optional extensions after the local capstone

## Real semantic retrieval and generation
Enable RUN_OLLAMA in modules 4-7. Compare keyword, fixture and actual embedding retrieval on paraphrased queries. Keep separate provider indexes. Record model digest, dimensions, chunk configuration and dataset hash. Fill in human_review.csv; do not report source-check pass rate as factual answer accuracy.

## Chroma / pgvector
The runnable Chroma extension is module 14. pgvector is a separate implementation exercise: create a dimension-specific vector column, parameterize inserts/queries, record model identity, delete stale source hashes, and compare exact vs approximate retrieval. Do not assume extension availability in an existing PostgreSQL image.

## LangGraph recovery
Module 15 uses actual LangGraph and a SQLite checkpointer. It pauses before staging, then explicitly resumes. Compare its checkpoint history with the core JSON teaching runner. For real public writes, keep approval state and an idempotency ledger in durable storage; a checkpoint alone does not make external side effects exactly-once.

## Multi-agent comparison lab
Implement one evidence-search role and one answer-review role using the same validated tools. Run the exact same evaluation dataset against the single-agent baseline. Report tool calls, latency and correctness; keep multiple agents only if they improve results. A second model agreeing is not independent factual verification.

## Performance and big-data lab
Generate reproducible local CSV/Parquet datasets at 100 MB, 1 GB and a size your disk/RAM supports. Compare partitions, explain plans, caching and joins in Spark UI. Measure spill/disk use; never collect raw data to Python. The bundled fixture is only nine records.

## Databricks handoff
First verify your account's current job/API and compute capabilities. Run the same transformation on a synthetic dataset; compare schema and aggregates before integrating. Keep credentials outside notebooks. Free Edition capabilities may differ from paid workspaces.

## Domain staging and publication
Start with public/synthetic aggregates only. Decide whether the domain serves a static JSON artifact or calls an authenticated backend. Verify your Namecheap/Cloudflare setup before choosing deployment. Build a staging path, output validation, backup, approval record and rollback. Never expose Spark UI, Ollama, database ports or Jupyter directly as the dashboard backend.

## Monitoring
Add health, data freshness, row counts, quarantine fraction, evaluation score, model/index identity and latency dashboards. Create an intentional bad-data exercise and a model-unavailable exercise. Publish the last successful artifact when appropriate and display freshness honestly.

## Documentation sources
https://docs.delta.io/releases/
https://github.com/delta-io/delta/releases/tag/v3.0.0
https://spark.apache.org/docs/3.5.0/
https://docs.ollama.com/api/embed
https://docs.ollama.com/capabilities/tool-calling
https://docs.ollama.com/capabilities/structured-outputs
https://docs.langchain.com/oss/python/langgraph/persistence

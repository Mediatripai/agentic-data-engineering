# Validation completed

## Executed successfully
- Exact matching runtime: Python PySpark 3.5.0, JVM Spark 3.5.0, Scala 2.12, bundled Delta 3.0.0. Linux authoring host used Python 3.12 and Java 21; your existing Java 17 container remains the intended deployment.
- Final clean-state run: environment check + all 12 demos + all 12 worked solutions (25 executable notebooks). Live-model and optional extension flags remained disabled in this base run.
- All 43 notebook files passed notebook-schema validation and all Python cells/modules passed syntax checks. Labs intentionally contain TODOs; use Solutions only after attempting them.
- Actual Delta writes, replay protection, quarantine, silver deduplication, gold totals and query plans. Expected bronze/silver/quarantine counts: 9/5/3; total 390 synthetic kWh.
- Actual SQLite index replacement and stale/deleted document removal.
- Extractive RAG baseline, expected-source/abstention smoke checks, invalid argument/tool rejection, bounded fixture tool loops, stale checkpoint rejection, local review-digest validation, publication preservation on bad metrics and rollback.
- Actual Chroma retrieval with explicit fixture vectors.
- Actual LangGraph SQLite checkpoint persistence and pause/resume.
- FastAPI health, metrics and search via TestClient.
- Ollama API request/response contracts tested with mocked responses, including invalid citation rejection and a model-tool-loop response sequence. This is not live model validation.
- Synthetic performance generator smoke-tested at 1,000 rows / 2 partitions. No large-data performance claim is made.

## Not executed here
- Live Ollama model inference, actual semantic embedding quality, and the live-model integrated capstone: no local Ollama service/weights were available.
- Windows PowerShell installer, Docker integration on your machine, Task Scheduler, public-domain deployment, Databricks integration, OCR, and actual PDF extraction fixtures.
- Fully disconnected/network-isolated execution was not tested. Runtime base lessons only use local files and bundled JARs; optional features require preinstalled packages/models.

## Interpretation
The four-question automated smoke evaluation checks expected source selection and abstention. It does not prove generated-answer correctness or general retrieval performance. Complete human_review.csv and expand the test set. The fixture hash embeddings and scripted agent are explicitly labeled; they are not semantic embeddings or model reasoning.

## Reproduce
From the course root in a compatible kernel environment: python Resources/validate_base.py
This writes only to course runtime (or C2_RUNTIME) and exercises synthetic local publication. Use a clean runtime or new run IDs when source inputs change.

# Course 2: Applied AI, RAG and Agentic Data Engineering
For your EXISTING data engineering container. No new container, Dockerfile, or compose stack.

## Install
Extract this ZIP. Open PowerShell in the extracted Course_2_Agentic_Data_Engineering folder:
`powershell -ExecutionPolicy Bypass -File .\Install-IntoSuite.ps1`
The installer discovers the container's default user's home and UID/GID (including /home/mtai), checks PySpark 3.5.0, refuses to overwrite an existing course folder, copies files and assigns ownership. It does not change installed dependencies or databases.
If you want to set your confirmed path explicitly, append `-Destination /home/mtai/work/Course_2_Agentic_Data_Engineering` to the installer command.
Open your existing Jupyter at http://localhost:8888. Navigate to work/Course_2_Agentic_Data_Engineering.
Restart the kernel, run 00_Environment_Check.ipynb, then 00_Course_Overview.ipynb.
If Jupyter's root differs, copy the folder to an already visible writable notebook directory instead. You do not need to edit your existing compose file.

## Compatibility corrections
Python PySpark and JVM Spark must both be 3.5.0. Scala must be 2.12.x; Java 11/17 is recommended for your image. Delta 3.0.0 JARs are bundled, NOT 3.3.0. No Python delta-spark installation is required by the SQL-based helper. Course 1's loaded JVM cannot be repaired by importlib.reload: use a fresh kernel.
Do not mix multiple Delta versions through SPARK_HOME/jars, spark.jars.packages, PYSPARK_SUBMIT_ARGS, or an already-running session. This helper catches some common conflicts, not every possible classpath source.
Keep Course 1 and Course 2 in separate folders/kernels. Nothing here modifies Course 1.

## What runs offline?
Base notebooks need only your existing Spark/Jupyter runtime plus Python's standard library and bundled jars/data. They execute real Spark/Delta ETL, SQLite index scans with lexical hash vectors, extractive answers, fixture tool loops, JSON checkpoints, evaluation and local publication.
Hash vectors are NOT learned semantic embeddings. The fixture agent is NOT a model-based reasoning agent. The evaluation's source checks do NOT prove answer correctness. Notebook titles and output modes make these distinctions explicit.
Ollama live paths call actual embedding/chat/tool APIs with no fallback. First download your models while online. Optional Chroma, LangGraph, FastAPI and PDF extraction packages also need prior installation.

## Connect the container to host Ollama
Set these at the beginning of a notebook, before live-model calls:
```python
import os
os.environ['OLLAMA_URL']='http://host.docker.internal:11434'
os.environ['EMBED_MODEL']='nomic-embed-text:latest'
os.environ['CHAT_MODEL']='qwen3.5:9b'
```
Use your actual locally installed model identifiers; chat model must support tools/structured JSON for the relevant exercises.
Run `c2.http_json('/api/tags')` to check connectivity. This does not download anything.
If unavailable, verify Ollama's host listener and firewall. A loopback-only Windows listener may not accept container connections. Do not expose the service to the public internet; permit only the intended Docker host connection. Native Linux may need host-gateway mapping in your existing service configuration.
The same embedding model/tag and dimensions must be used for index and query. Record immutable model digest for reproducible experiments; changing a tag's weights also requires an index rebuild even if the name is unchanged.

## Lesson order
Run numbered Demo then Lab. Solutions contain working answers; attempt the lab first. Most lessons initialize their own prerequisites. Core state lives in runtime, separate from inputs. Close unused Spark kernels to conserve memory and avoid writer conflicts.
There is one writer to the course tables/index/checkpoints at a time. Do not schedule overlapping jobs.

## Optional packages without replacing Spark
Use an isolated kernel environment or inspect a pip dry run before installing requirements-optional.txt. No package installation commands are executed by notebooks. The optional requirements pin the direct versions tested during authoring, but are not a full transitive lockfile; compatibility must still be checked on your environment.
For an offline machine, prepare a wheelhouse online for the target OS/Python/architecture and install with --no-index --find-links. Spark, models, and optional wheels are not included in this ZIP except the two Delta jars.

## Optional local API
After FastAPI/uvicorn are prepared, start from course root inside the container:
`python -m uvicorn Resources.api:app --host 127.0.0.1 --port 8000`
Inside the notebook use urllib to call http://127.0.0.1:8000/health or /metrics. This loopback binding is intentionally not reachable from your Windows browser. For a host-facing service, configure authentication and an explicit loopback host port mapping before changing the bind address. The provided HTML dashboard instead opens exported JSON with a file picker and needs no network service.
Do not publish the demonstration API directly on your domain.

## Capstone and scheduling
From course root: `python Resources/run_capstone.py --run-id experiment_01`.
A completed run stages a local artifact; it does not publish. Inspect runtime/staged.json, then call c2.publish with its exact SHA-256 and a training reviewer label to write runtime/published/summary.json. Publication is not exposed as an agent tool or API endpoint.
To schedule, use your existing Windows Task Scheduler or container scheduler to invoke the fixed script. The container must be running. Use a new run ID for changed inputs. This is single-writer teaching orchestration, not a high-availability scheduler.
A crash after a side effect and before checkpoint persistence can repeat the step. Delta transaction IDs/full index replacement provide limited idempotence, not a general exactly-once guarantee.

## Actual-model integrated capstone
After confirming Ollama connectivity and setting EMBED_MODEL/CHAT_MODEL, run:
`python Resources/run_live_capstone.py`
This uses real Ollama embeddings, actual model-generated answers, live source/abstention checks, and the model-based agent with the Ollama index. Failures stop the run; no fixture fallback occurs. Live checks are smoke tests, not a replacement for human factual review. No publication is automatic.
This route cannot run without the models/service and was not live-model tested during authoring.

## Boundaries and next integrations
Structured data is authoritative for totals; RAG supports document explanations. No agent arbitrary shell/SQL execution, no real client records, and no cloud credentials are included.
Databricks and live domain publishing are optional exercises in EXTENSIONS.md, not configured integrations. Multi-agent work is a comparison exercise; it is not required by the base capstone.
See VALIDATION.md for what actually ran during authoring.

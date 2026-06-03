# Astro CLI (Astronomer) + Airflow + external Docker Spark cluster — verified research (June 2026)

> Purpose: build a verified local learning setup where a local **Astro** Airflow project orchestrates Spark jobs running on a **separate** Docker Spark standalone cluster (Spark master/workers + MinIO + Postgres). For the Vietnamese DE course, Week 8 (Orchestration with Airflow).
> All versions and mechanisms below were cross-verified against primary sources (docs.astronomer.io, airflow.apache.org, the apache-airflow-providers-apache-spark docs/PyPI, and the astronomer/astro-cli GitHub) as of **2026-06-04**.

---

## TL;DR recommendation

- **Teach Airflow 3.x via Astro Runtime 3.x** (current default). It is GA/production-ready (Airflow 3.0 GA 22 Apr 2025; the line is now at 3.2.x). The `apache-airflow-providers-apache-spark` provider (6.0.x, min Airflow 2.11) is backwards-compatible and **runs on Airflow 3.x**, so `SparkSubmitOperator` works. Keep Airflow **2.x (Astro Runtime 13.x / Airflow 2.11)** as a documented fallback only if a specific provider/tutorial breaks.
- **For the external Spark cluster, use `SparkSubmitOperator` + ONE shared Docker network** (collapse the two composes onto a single network), not "two networks bridged ad hoc." This is the most educational and production-aligned pattern.
- The Spark **driver runs inside the Astro `scheduler` container** (LocalExecutor) in **client** deploy-mode. So the scheduler image needs **Java + the Spark `spark-submit` binary**, and the scheduler must be **on the same network** as `spark-master` so executors can connect **back** to the driver.
- **Biggest pitfalls:** the **8080 port clash** (Airflow api-server UI 8080 vs Spark master UI 8080) and the **auto-named-network footgun** (Compose renames networks `<dir>_<name>` unless you set an explicit `name:`).

---

## 1) Versions (2025–2026) and Airflow 2.x vs 3.x

### Exact current versions

| Component | Current version (June 2026) | Underlying Airflow | Source |
|---|---|---|---|
| **Astro CLI** | **v1.42.1** (published 2026-05-09) | n/a | github.com/astronomer/astro-cli/releases (GitHub API `releases/latest`) |
| **Astro Runtime (Airflow 3 line)** | **3.2-5** (latest patch in the 3.2 line); 3.2-2 "Upgraded to Airflow `3.2.0+astro.1`" | **Airflow 3.2.x** | docs.astronomer.io Runtime release notes |
| **Astro Runtime (Airflow 2 line, fallback)** | **13.x** (e.g. `runtime:13.2.0`) "Upgrade to Airflow `2.11.0+astro.3`" | **Airflow 2.11.x** | docs.astronomer.io Runtime release notes |
| **Apache Airflow (OSS stable)** | **3.2.x** (docs reference 3.2.1 / 3.2.2) | — | airflow.apache.org/docs |
| **apache-airflow-providers-apache-spark** | **6.0.2** (2026-05-23); min Airflow **2.11.0**; PySpark made *optional* in 6.0.0 | works on 2.11 **and** 3.x | PyPI + provider changelog |

> Note: Astro CLI versions slowly; **1.42.x is the current 2026 line** (the GitHub `releases/latest` API confirms v1.42.1 dated 2026-05-09). Runtime patch tags use the `MINOR-PATCH` form, e.g. `3.2-5`. Runtime images are tagged like `quay.io/astronomer/astro-runtime:<version>` and selected via the Dockerfile `FROM` line.

### Is Airflow 3.x production-ready, and should a 2025–2026 beginner course teach it?

- **Yes, production-ready.** Airflow **3.0 went GA on 22 April 2025**; the line has since matured to **3.2.x** and is the **default in current Astro Runtime**. Early-adopter commentary notes the usual "first few point releases" rough edges (minor UI/scheduler quirks), now largely settled by 3.2.
- **Recommendation: teach Airflow 3.x.** For a *new* mid-2026 beginner course, 3.x is the right default — it is what current Astro provisions, the UI/dev experience is dramatically better, and the Spark provider supports it. The deciding factor (provider support for `SparkSubmitOperator`) is satisfied.
- **Employability nuance to tell students:** a large share of *existing* production estates are still on Airflow **2.x**. So: learn 3.x concepts and UI, but be explicitly aware of the 2→3 differences below (employers may run 2.10/2.11). Keep the 2.x fallback documented.

### Key Airflow 3 differences a beginner MUST know

| Area | Airflow 2.x | Airflow 3.x (what changed) |
|---|---|---|
| **UI** | Flask/legacy UI | **Brand-new React UI + FastAPI backend**; dark mode, asset- and task-oriented views, fewer clicks, dashboards/health |
| **Webserver process** | `webserver` | renamed to **`api-server`** (the Astro container is now `api-server`) |
| **DAG processing** | embedded in scheduler | **standalone `dag-processor`** component |
| **DAG storage** | dags folder only | **DAG bundles** + **DAG versioning** — a run completes on the version it started with; runs are tagged with their DAG version |
| **SubDAGs** | `SubDagOperator` | **removed** — use **TaskGroups**, **Assets**, and **data-aware/event-driven scheduling** instead |
| **Scheduler/backfills** | backfill via CLI | **scheduler-managed backfills**, triggerable/monitorable from UI/API; more event-driven scheduling |
| **Task execution** | in-process | **Task SDK / Task Execution Interface** (tasks can run in isolated/remote environments) |
| **Provider split** | FAB bundled | Flask-AppBuilder auth moved to a **separate provider package**; CLI leans toward API-based remote access |

For a beginner: focus on the **new UI**, `@dag/@task` TaskFlow (unchanged and idiomatic), and "no SubDAGs → use TaskGroups." DAG bundles/versioning is a "nice to know."

---

## 2) Astro project structure & CLI basics

`astro dev init` (run in an empty folder) scaffolds:

```
.
├── dags/                      # your DAG .py files (mounted into scheduler + api-server)
├── Dockerfile                 # FROM quay.io/astronomer/astro-runtime:<version> — customize the image here
├── requirements.txt           # Python packages / provider packages (e.g. apache-airflow-providers-apache-spark)
├── packages.txt               # OS-level (apt) packages (e.g. openjdk for Java, procps)
├── include/                   # extra files: SQL, PySpark job scripts, configs (mounted to /usr/local/airflow/include)
├── plugins/                   # custom Airflow plugins
├── airflow_settings.yaml      # LOCAL-ONLY connections/variables/pools (plain text; do NOT deploy secrets)
├── .astro/
│   ├── config.yaml            # local run config: project name, ports, postgres creds, dev.mode
│   └── dag_integrity_exceptions.txt  # DAGs to skip in `astro dev parse`
├── .env                       # env vars for the local environment
└── tests/                     # DAG tests
```

> With **remote execution** enabled you may also see `Dockerfile.client`, `requirements-client.txt`, `packages-client.txt` — not needed for local learning.

**CLI commands**
- `astro dev start` — builds the image and starts the local Airflow. On **Airflow 3 / Runtime 3.x** that is the container set: **`postgres`, `db-migration`, `scheduler`, `dag-processor`, `api-server`, `triggerer`** (LocalExecutor; **the `scheduler` runs your tasks**).
- `astro dev stop` — stops containers, **preserves** connections/Variables/task history (metadata DB volume kept).
- `astro dev restart` — rebuilds the image and restarts (use after editing `Dockerfile`/`requirements.txt`/`packages.txt`).
- `astro dev parse` — static-parses DAGs; `astro dev object import` — loads `airflow_settings.yaml` connections/variables into the running env.
- **Standalone mode** (`astro config set dev.mode standalone` or `astro dev start --standalone`) runs Airflow without Docker for speed — **but it has NO docker-compose.override.yml and no `airflow` Docker network, so it cannot be used for the shared-network Spark pattern.** Use the **default Docker/container mode** for this course.

**Ports (defaults)** — set in `.astro/config.yaml`, change with `astro config set`:
- Airflow **UI = 8080** (Airflow 2: webserver; Airflow 3: api-server, mapped `host:8080 → container:8080`)
- Airflow metadata **Postgres = 5432**
- Change the UI port to dodge the Spark-master clash:
  - Airflow 2: `astro config set webserver.port 8081`
  - **Airflow 3: `astro config set api-server.port 8081`**  ← use this on Runtime 3.x
  - Move metadata DB if needed: `astro config set postgres.port 5433`

**Adding a Python provider** — edit `requirements.txt` (then `astro dev restart`):
```
apache-airflow-providers-apache-spark==6.0.2
apache-airflow-providers-common-sql
```
**Adding OS packages** — edit `packages.txt`:
```
openjdk-17-jdk-headless
procps
```

---

## 3) THE KEY QUESTION — orchestrating Spark on an external Docker cluster from Astro Airflow

### The core problem (and why network design is the whole game)

`astro dev start` creates its own Compose project with a **bridge network named `airflow`** (declared at the bottom of the Astro CLI's Airflow-3 compose template as `networks: airflow: { driver: bridge }`; every Astro service joins it via `networks: - airflow`). Your Spark cluster + MinIO + Postgres live in a **separate** Compose project with **its own** network. By default the two cannot resolve each other's container names.

`SparkSubmitOperator` on a `spark://` standalone master defaults to **client deploy-mode**: the **Spark driver runs inside the Airflow task process** — which, under Astro's LocalExecutor, is the **`scheduler` container**. In client mode the **executors on the Spark workers connect *back* to the driver**. So reachability must be **mutual**: scheduler → `spark-master:7077` (submit) AND workers → driver (results/shuffle coordination). This is exactly why a **single shared network** beats any `docker exec`/socket hack.

### RECOMMENDED PATTERN (local learning): `SparkSubmitOperator` + ONE shared Docker network

**Why:** it teaches the real production mechanism (a Spark Connection, client/cluster deploy-mode, spark-submit), keeps DAG code clean and portable, and is the most transferable skill. The only cost is adding Java + Spark to the Astro image. Tradeoff vs alternatives stated below.

#### Step 1 — Give the Spark cluster's network a STABLE, EXPLICIT name

In the **Spark/course `docker-compose.yml`**, define the network with an explicit `name:` so Compose does **not** auto-rename it `<projectdir>_default` (the footgun):

```yaml
# course Spark compose (spark-master, spark-worker, minio, postgres ...)
networks:
  de_shared:
    name: de_shared          # <-- explicit, stable name; not "<dir>_default"
    driver: bridge

services:
  spark-master:
    image: bitnami/spark:3.5     # match your course Spark version
    container_name: spark-master
    environment:
      - SPARK_MODE=master
    ports:
      - "7077:7077"            # submit / RPC
      - "8090:8080"            # master UI remapped to 8090 to avoid the 8080 clash (see pitfalls)
    networks: [de_shared]
  spark-worker:
    image: bitnami/spark:3.5
    environment:
      - SPARK_MODE=worker
      - SPARK_MASTER_URL=spark://spark-master:7077
    networks: [de_shared]
  # minio, postgres ... also on networks: [de_shared]
```

#### Step 2 — Attach the Astro scheduler (and api-server) to that same network via `docker-compose.override.yml`

Create `docker-compose.override.yml` in the **Astro project root** (Astro merges it into its generated compose). Declare the course network as **external** and join the Airflow-3 services to it. **Use the real Airflow-3 service names** (`scheduler`, `api-server`, plus `triggerer`/`dag-processor` if a task could run there):

```yaml
# Astro project root: docker-compose.override.yml
networks:
  de_shared:
    external: true            # the network created by the course compose (Step 1)

services:
  scheduler:                  # LocalExecutor -> your Spark task + driver run HERE
    networks:
      - airflow               # keep Astro's own internal network
      - de_shared             # + join the Spark/MinIO network
  triggerer:
    networks:
      - airflow
      - de_shared
  api-server:                 # optional, if the UI needs to reach Spark/MinIO
    networks:
      - airflow
      - de_shared
```

> Bring the **course compose up first** (so `de_shared` exists), then `astro dev start`. Verify reachability:
> `docker exec -it <project>_scheduler ping -c1 spark-master` (or `nc -zv spark-master 7077`).
> Equivalent alternative: instead of joining Astro→Spark, you can join the Spark services to Astro's `airflow` network by declaring `networks: airflow: { external: true }` in the *Spark* compose. Either way, **one shared network**.

#### Step 3 — Put Java + spark-submit in the Astro (scheduler) image

`SparkSubmitOperator` shells out to the `spark-submit` binary, which needs Java on PATH.

**RECOMMENDED — install a matching Spark distribution + JDK in the `Dockerfile`** (robust; guarantees `SPARK_HOME`/`JAVA_HOME`/PATH are set and the spark-submit version matches the cluster). Add the provider to `requirements.txt` and OS packages to `packages.txt`, then build via the Dockerfile:
```dockerfile
FROM quay.io/astronomer/astro-runtime:3.2-5

USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
      openjdk-17-jdk-headless procps wget && \
    rm -rf /var/lib/apt/lists/*

ENV SPARK_VERSION=3.5.5 HADOOP_VERSION=3
RUN wget -q "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
      -O /tmp/spark.tgz && \
    tar -xzf /tmp/spark.tgz -C /opt && \
    ln -s /opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION} /opt/spark && \
    rm /tmp/spark.tgz
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER astro
```
`requirements.txt`:
```
apache-airflow-providers-apache-spark==6.0.2
apache-airflow-providers-common-sql
```
Then `astro dev restart`. Verify in the scheduler: `docker exec <project>_scheduler spark-submit --version`.

> **Avoid the "just pip-install the extra" shortcut.** `apache-airflow-providers-apache-spark[pyspark]` (provider 6.0.0 made PySpark optional) does NOT reliably put `spark-submit` on PATH (PySpark's copy lives under `site-packages/pyspark/bin`) and it sets neither `JAVA_HOME` nor `SPARK_HOME` — a beginner's first task will likely fail with `spark-submit: command not found`. Only use it if you have verified `spark-submit --version` works inside the scheduler; otherwise use the Dockerfile above. Either way, pin the Spark/PySpark major to the cluster (Spark 3.5 ↔ 3.5).

#### Step 4 — Create the Spark Connection (Astro-native, via `airflow_settings.yaml`)

The provider's connection type is **`spark`**, port **7077**. **Host:** you may put either the bare service name `spark-master` OR the full `spark://spark-master` — the provider parses the `spark://` scheme correctly ("the master URL will be parsed correctly without needing repeated prefixes such as `spark://spark://...`"), so both work; the scheme form is unambiguous.

**Extra-field key names (IMPORTANT — two forms exist):**
- In the **Extra JSON** (the Connection UI Extra box, and `conn_extra` here) use **hyphenated** keys: `{"deploy-mode": "client", "spark-binary": "spark-submit", "queue": "default"}`. You can also pass arbitrary Spark conf here, e.g. `{"spark.executor.memory": "1g"}`.
- In the **URI / env-var** form (`AIRFLOW_CONN_SPARK_DEFAULT='spark://spark-master:7077?deploy-mode=client&spark_binary=spark-submit'`) the binary key is **`spark_binary`** (underscore) while `deploy-mode` stays hyphenated. (A wrong key is silently ignored — defaults are `deploy-mode=client`, binary `spark-submit`, so the demo still runs, but `spark3-submit` would be ignored.)

Seed it locally so it survives restarts:
```yaml
# airflow_settings.yaml  (conn_extra takes a JSON string)
airflow:
  connections:
    - conn_id: spark_default
      conn_type: spark
      conn_host: spark://spark-master      # docker service name on the shared network (bare 'spark-master' also OK)
      conn_port: 7077
      conn_extra: '{"deploy-mode": "client", "spark-binary": "spark-submit", "queue": "default"}'
  variables: []
  pools: []
```
Load it: `astro dev object import` (or recreate via the UI: **Admin → Connections → + → Connection Type "Spark"**, Host `spark://spark-master`, Port `7077`, Extra `{"deploy-mode":"client","spark-binary":"spark-submit"}`).

#### Step 5 — Minimal working DAG (TaskFlow + SparkSubmitOperator)

Put the PySpark job in `include/jobs/` (mounted at `/usr/local/airflow/include/jobs/`). `SparkSubmitOperator` is a classic operator; wrap orchestration in the TaskFlow `@dag` and use `@task` for the surrounding Python steps:

```python
# dags/spark_etl.py
from datetime import timedelta
from airflow.sdk import dag, task          # Airflow 3 Task SDK; on 2.x: from airflow.decorators import dag, task
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from pendulum import datetime

@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["spark", "course"],
)
def spark_etl():

    @task
    def pre_check() -> str:
        # idempotent setup / param prep
        return "/usr/local/airflow/include/jobs/transform.py"

    submit = SparkSubmitOperator(
        task_id="spark_transform",
        conn_id="spark_default",
        application="/usr/local/airflow/include/jobs/transform.py",
        name="course_transform",
        # client mode default; executors connect back to the driver in the scheduler container
        conf={
            # S3A -> MinIO (cluster + driver both need these)
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "minioadmin",
            "spark.hadoop.fs.s3a.secret.key": "minioadmin",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            # Driver-reachability FALLBACK (uncomment only if executors can't reach the driver):
            # "spark.driver.host": "scheduler",          # the scheduler's name/alias on de_shared
            # "spark.driver.bindAddress": "0.0.0.0",
        },
        packages="org.apache.hadoop:hadoop-aws:3.3.4",   # for s3a://; match Hadoop version
        total_executor_cores=2,
        executor_cores=1,
        executor_memory="1g",
        verbose=True,
    )

    pre_check() >> submit

spark_etl()
```

> **Reachability honesty:** on a single shared bridge network the driver's container IP is normally reachable by the workers, so client mode usually works with **no** extra config (the common Medium walkthroughs set nothing). **If** you see executors hanging / "Failed to connect to driver", set `spark.driver.host=<scheduler alias>` and `spark.driver.bindAddress=0.0.0.0` via `conf=` (the commented lines). Document this as the known fallback rather than assuming it's never needed.

### Alternatives (and why not, for learning)

| Pattern | How | Pros | Cons (for a beginner course) |
|---|---|---|---|
| **BashOperator / DockerOperator + `docker exec spark-master spark-submit ...`** | Mount the host Docker socket into the scheduler; exec into the Spark master container | No image build; "submit runs literally on the master" so reachability is trivial | **Mounting the docker socket is a security smell**, teaches nothing transferable (no Spark Connection, no deploy-mode), brittle paths. Avoid except as a 5-min demo. |
| **SSHOperator** | SSH from scheduler into the Spark master and run spark-submit | Mirrors some real on-prem setups | Needs an SSH server + keys in the Spark image; more moving parts; still not the "Airflow-native" way. |
| **Apache Livy + LivyOperator** | Run a Livy REST server in front of the cluster; submit via HTTP | Decouples Airflow from spark-submit/Java entirely; great for prod/multi-tenant | Extra service to run/learn; over-engineered for a first course. Mention as "the scalable production option." |
| **`SparkSubmitOperator` + shared network (RECOMMENDED)** | As above | Airflow-native, real Connection + deploy-mode, portable, no socket | Must add Java + spark-submit to the image (one-time Dockerfile step). |

---

## 4) DAG authoring best practices (2025–2026)

- **TaskFlow API (`@dag`, `@task`)** for Python logic and XCom-passing — cleaner than classic operators and the idiomatic default. **Mix with classic operators** (like `SparkSubmitOperator`) where a dedicated operator exists; don't reinvent operators inside `@task`. (Airflow 3 import: `from airflow.sdk import dag, task`; Airflow 2: `from airflow.decorators import dag, task`.)
- **Idempotency:** a task re-run must produce the same result — write to deterministic partitions/paths, use `MERGE`/upsert or delete-then-insert keyed by the run's logical date, never blind `INSERT`.
- **`catchup=False`** by default for learning/most pipelines (prevents a backfill storm of runs from `start_date` to now). Turn on intentionally only when you want historical backfills.
- **Retries:** set `retries` + `retry_delay` (e.g. `retries=2, retry_delay=timedelta(minutes=5)`) in `default_args`; consider `retry_exponential_backoff=True` and per-task `execution_timeout`.
- **Scheduling:** prefer presets/`cron` for simple cases (`schedule="@daily"`, `"0 6 * * *"`); use **timetables**/asset (data-aware) scheduling for irregular or event-driven cadences. (`schedule_interval` is the old kwarg; `schedule` is current.)
- **Connections & Variables, NOT secrets in code:** store credentials/hosts in **Connections** and config in **Variables** (UI, `airflow_settings.yaml` locally, or env vars `AIRFLOW_CONN_*` / `AIRFLOW_VAR_*`). Never hardcode passwords/keys in the DAG. Use a secrets backend in prod.
- **Dependencies:** express with `>>`/`<<` or TaskFlow call-chaining; group related tasks with **TaskGroups** (SubDAGs are gone in Airflow 3).

Idiomatic mini-example:
```python
from airflow.sdk import dag, task        # Airflow 3
from datetime import timedelta
from pendulum import datetime

@dag(schedule="@daily", start_date=datetime(2026,1,1), catchup=False,
     default_args={"retries": 2, "retry_delay": timedelta(minutes=5)}, tags=["etl"])
def daily_orders():
    @task
    def extract() -> list[dict]: ...
    @task
    def transform(rows: list[dict]) -> list[dict]: ...
    @task
    def load(rows: list[dict]) -> None: ...        # idempotent upsert keyed by date
    load(transform(extract()))
daily_orders()
```

---

## 5) Data quality in Airflow

Run DQ checks as **first-class Airflow tasks** so a failing check **fails the pipeline before bad data propagates**. Two idiomatic options (provider: `apache-airflow-providers-common-sql`, add to `requirements.txt`):

**SQL check operators** (declarative, observable per-check in logs):
```python
from airflow.providers.common.sql.operators.sql import (
    SQLColumnCheckOperator, SQLTableCheckOperator,
)

col_checks = SQLColumnCheckOperator(
    task_id="column_checks",
    conn_id="postgres_dwh",
    table="curated.orders",
    column_mapping={
        "order_id": {"null_check": {"equal_to": 0}, "unique_check": {"equal_to": 0}},
        "amount":   {"min": {"geq_to": 0}},
    },
)

table_checks = SQLTableCheckOperator(
    task_id="table_checks",
    conn_id="postgres_dwh",
    table="curated.orders",
    checks={"row_count_check": {"check_statement": "COUNT(*) > 0"}},
)
```
- `SQLColumnCheckOperator` runs many per-column checks (null/unique/min/max/distinct) in one task via `column_mapping`.
- `SQLTableCheckOperator` runs table-level assertions (`check_statement` returning a boolean per row/aggregate).
- Both fail the task (and downstream) when any check fails.

**Python `@task` assertion** (for non-SQL/lightweight checks):
```python
@task
def assert_quality(df_path: str):
    import pandas as pd
    df = pd.read_parquet(df_path)
    assert df["order_id"].is_unique, "duplicate order_id"
    assert (df["amount"] >= 0).all(), "negative amount"
```
> For the course's later dbt week, mention `dbt test` as the warehouse-side equivalent; SQL check operators are the Airflow-native counterpart.

---

## Pitfalls checklist

1. **8080 PORT CLASH (the big one).** Airflow UI (api-server) defaults to **host 8080**; the **Spark master UI also defaults to 8080**. Remap one:
   - Airflow 3: `astro config set api-server.port 8081` (Airflow 2: `webserver.port 8081`), **or**
   - remap the Spark master UI in the Spark compose: `- "8090:8080"` (keep submit port `7077` unchanged).
2. **Auto-named-network footgun.** Compose names networks `<projectdir>_<name>`. **Set an explicit `name: de_shared`** on the shared network in the Spark compose, then reference that exact name as `external: true` in Astro's override — otherwise the override attaches to a network that doesn't exist and resolution silently fails.
3. **Standalone mode can't bridge.** `astro dev start --standalone` has no Docker network / no override file. Use **default Docker mode** for the Spark pattern.
4. **Driver reachability (client mode).** Driver runs in the **`scheduler`** container; executors connect back. Usually fine on a shared network; if not, set `spark.driver.host`/`spark.driver.bindAddress` via `conf=`.
5. **Java/spark-submit missing.** `SparkSubmitOperator` needs `spark-submit` + Java **in the Astro image** — add via `packages.txt` (`openjdk-17-jdk-headless`) and either the `[pyspark]` extra or a Spark distro in the `Dockerfile`. Then `astro dev restart`.
6. **Version skew.** Match **spark-submit/PySpark major to the cluster** (Spark 3.5 ↔ pyspark/spark-submit 3.5) and the `hadoop-aws` jar to the Hadoop version (`3.3.4`) for `s3a://`/MinIO. Mismatch = cryptic `ClassNotFound`/protocol errors.
7. **Wrong service names in the override.** On Airflow 3 the web process is **`api-server`** (not `webserver`) and there's a separate **`dag-processor`**; target **`scheduler`** (and optionally `triggerer`/`api-server`) for the network attach. Old blog overrides referencing `webserver`/`worker` are wrong for Runtime 3.x + LocalExecutor.
8. **Start order.** Bring the **course compose up first** (creates `de_shared`), then `astro dev start`. If Astro starts first, `external: true` fails because the network doesn't exist yet.
9. **MinIO endpoint inside the cluster.** Spark executors reach MinIO by its **docker service name** (`http://minio:9000`), not `localhost`. Set `spark.hadoop.fs.s3a.endpoint=http://minio:9000` and `path.style.access=true`.
10. **`packages=` triggers a Maven/Ivy download on first run.** `packages="org.apache.hadoop:hadoop-aws:..."` makes spark-submit resolve jars from Maven Central at submit time, so the **scheduler container needs internet egress** (first run is slow; offline = failure). To avoid it, bake the jars into `$SPARK_HOME/jars` in the Dockerfile instead.
11. **Secrets.** `airflow_settings.yaml` stores connections in **plain text** — fine for local learning, never commit real secrets / never use for prod.

---

## Sources

- [Releases · astronomer/astro-cli (GitHub)](https://github.com/astronomer/astro-cli/releases) — Astro CLI v1.42.1, 2026-05-09 (confirmed via `releases/latest` API)
- [Astro Runtime release notes — Astronomer Docs](https://www.astronomer.io/docs/astro/runtime-release-notes) — Runtime 3.2-5; 3.2-2 → Airflow 3.2.0+astro.1; 13.x → Airflow 2.11.0+astro.3
- [Astro Runtime maintenance & lifecycle policy — Astronomer Docs](https://docs.astronomer.io/astro/runtime-version-lifecycle-policy)
- [apache-airflow-providers-apache-spark · PyPI](https://pypi.org/project/apache-airflow-providers-apache-spark/) — 6.0.2 (2026-05-23), min Airflow 2.11.0, PySpark optional since 6.0.0
- [Apache Spark provider — changelog](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/changelog.html)
- [Apache Spark provider — Spark Submit connection](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/connections/spark-submit.html) — conn_type `spark`, host, port, deploy-mode, spark-binary
- [Apache Spark Operators — provider docs](https://airflow.apache.org/docs/apache-airflow-providers-apache-spark/stable/operators.html)
- [Providers — apache-airflow-providers (support/back-compat policy)](https://airflow.apache.org/docs/apache-airflow-providers/) — providers backwards-compatible; run on recent 2.x and 3.x
- [Apache Airflow 3 is GA! — Airflow blog (22 Apr 2025)](https://airflow.apache.org/blog/airflow-three-point-oh-is-here/)
- [Upgrading to Airflow 3 — Airflow docs](https://airflow.apache.org/docs/apache-airflow/stable/installation/upgrading_to_airflow3.html)
- [DAG Bundles — Airflow docs](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/dag-bundles.html)
- [astro dev init — Astronomer Docs](https://www.astronomer.io/docs/astro/cli/astro-dev-init)
- [Run your Astro project locally — Astronomer Docs](https://www.astronomer.io/docs/astro/cli/run-airflow-locally) — docker-compose.override.yml, container vs standalone
- [Configure the Astro CLI — Astronomer Docs](https://www.astronomer.io/docs/astro/cli/configure-cli) — `api-server.port` / `webserver.port` / `postgres.port`
- [Develop your Astro project — Astronomer Docs](https://www.astronomer.io/docs/astro/cli/develop-project) — airflow_settings.yaml connections; `astro dev object import`
- [astro-cli Airflow-3 compose template (GitHub raw)](https://raw.githubusercontent.com/astronomer/astro-cli/main/airflow/include/airflow3/composeyml.go.tmpl) — services scheduler/dag-processor/api-server/triggerer/postgres; network `airflow` (bridge)
- [Run data quality checks using SQL check operators — Astronomer Docs](https://www.astronomer.io/docs/learn/airflow-sql-data-quality)
- [SQL Operators — common-sql provider docs](https://airflow.apache.org/docs/apache-airflow-providers-common-sql/stable/operators.html)
- [Setting up & connecting Airflow and Spark using Docker Compose — Medium (Nov 2025)](https://medium.com/@dkalouris/setting-up-and-connecting-airflow-and-spark-using-docker-compose-9773dec21bc8) — client deploy-mode, host `spark://spark-master`, port 7077

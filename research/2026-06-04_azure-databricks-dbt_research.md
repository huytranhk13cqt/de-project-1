# Research Report — Azure Databricks (cheap & safe) + dbt fundamentals

> Audience: beginner→junior DE course (2025–2026). Learner has a local stack (Spark 3.5.8, MinIO, Postgres 16, Airflow) and wants **Azure Databricks hands-on on a real Azure free account**, cost-sensitively. Course warehouse = Postgres.
> Verified against primary docs (learn.microsoft.com, docs.databricks.com, docs.getdbt.com, PyPI) in June 2026. **Cost claims involve real money** — items I'm <100% sure of are flagged 🔴.

---

# ⚠️ TL;DR — read this first

1. **Azure free account = $200 credit for 30 days + ~25 services free for 12 months + ~65 always-free services.** A credit/debit card is required (verification hold only, *not* charged). When the $200 or the 30 days runs out, **your subscription is DISABLED, not auto-charged.** You are never billed unless *you* manually upgrade to pay-as-you-go.
2. **Azure Databricks has NO free tier.** It bills **Azure VM compute + Databricks DBUs**, both against your subscription. The "14-day Trial" only waives **DBUs** — **the VMs still bill** (a real user burned ~$50 in 10 days on VMs/storage during the "free" trial).
3. **BIG CATCH for cost-sensitive learners:** the **default $200 Free-Trial subscription canNOT launch a classic Databricks cluster** (vCPU quota = 0, and Free-Trial subscriptions cannot request quota increases). Microsoft's own doc says you must **upgrade to pay-as-you-go, remove the spending limit, and request a vCPU quota increase** first — and that upgrade **re-enables auto-charge past $200**. So the cost-safety checklist below becomes **mandatory**, not optional.
4. **Safest zero-cost path = Databricks Free Edition (launched June 2025, replaced Community Edition).** Genuinely free forever, no card, serverless, quota-limited. It is **Databricks-hosted, NOT "Azure" Databricks** — but it's the right place to learn the Databricks/Spark/Delta/SQL skills at $0 risk. **Recommend Free Edition for the bulk of hands-on, and do the real "Azure Databricks" workspace once, briefly, with full cost guardrails.**
5. **dbt:** dbt Core **1.10 / 1.11** (1.11.x is current stable; 1.10.x still supported). Adapters install **separately** since 1.8: `pip install dbt-core dbt-postgres` (course Postgres) or `dbt-databricks` (Azure option).

---

# PART A — Azure Databricks cheaply & safely

## A.1 — Azure free account (2025–2026): exactly what you get

| Item | Detail (verified) |
|---|---|
| **Credit** | **USD $200** (in your billing currency) for the **first 30 days**. Unused credit is lost after 30 days. |
| **12-months-free services** | A limited quantity of ~25 popular services free for **12 months** from signup (e.g. 750 hrs B1S Linux + 750 hrs B1S Windows VMs, 5 GB blob (LRS hot), 250 GB SQL Database S0, 5 GB File storage, 15 GB bandwidth out, etc.). Quantities are **monthly and don't roll over**. 🔴 *Exact quantities shift over time — confirm the current list on the [free-services page](https://azure.microsoft.com/en-us/pricing/free-services) (no money risk: these are free allowances).* |
| **Always-free** | ~65+ services with an always-free tier (e.g. Azure Functions 1M req/mo, App Service 10 apps, Cosmos DB 1000 RU/s + 25 GB, 50 K MAU Entra ID, Azure DevOps for 5 users, many AI free tiers). |
| **Sign-up requires** | Phone number + **a credit card OR non-prepaid debit card** + a Microsoft or GitHub account. Card gets a **temporary authorization hold only — it is NOT charged** at sign-up. Limit: one free account per new customer. |
| **What happens at credit/30-day end** | **Subscription + services are DISABLED.** *"Your subscription and services are disabled when your credit runs out or expires at the end of 30 days. To continue using Azure services, you must upgrade your account."* → **No auto-charge.** You explicitly choose to upgrade to pay-as-you-go or the account stays off. |
| **If you DO upgrade to pay-as-you-go** | The **spending limit is removed** and you are billed at pay-as-you-go rates for anything beyond the free quantities. (You keep any unused $200 + the 12-month free services.) **This is the only state in which auto-charge applies.** |

**Two independent safety layers on a fresh free account:**
- **No auto-charge** at credit/trial end (subscription disabled instead).
- **Spending limit = $200, ON by default** on the free account: *"When your usage results in charges that exhaust your spending limit, the services that you deployed are disabled for the rest of that billing period… your Azure virtual machines are stopped and de-allocated. The data in your storage accounts are available as read-only."* You **cannot raise** this limit ($200 fixed); you can only **remove** it (= upgrade to PAYG).
- ⚠️ **A spending limit does NOT prevent ALL charges:** Azure Marketplace / third-party branded images (Oracle, some VM images), Entra ID P1/P2, support plans bill separately even with the limit set. (Not relevant to a basic Databricks lab, but worth knowing.)

## A.2 — Azure Databricks cost reality

**Confirmed: Azure Databricks has NO perpetual free tier.** Every running cluster bills **two separate line items**:

```
Total $/hr  =  (Azure VM $/hr)  +  (DBU/hr for that VM SKU  ×  $/DBU for the tier+workload)
              └── billed by Azure ──┘    └──────── billed by Databricks ────────┘
```

**Per-DBU rates (Premium tier, Classic compute, ~East US — cross-verified across Flexera + Lucent):**

| Workload | $/DBU (Premium, Classic) |
|---|---|
| **All-Purpose Compute** (interactive notebooks — what learners use) | **$0.55 / DBU** |
| Jobs Compute (automated) | **$0.30 / DBU** 🔴 (one secondary source quoted $0.15; lead with the All-Purpose figure — that's what a learner runs) |
| SQL Serverless | ~$0.70 / DBU (bundles the VM cost) |

> **Standard tier is being retired:** new Standard workspaces blocked after **2026-04-01**; existing Standard workspaces auto-upgraded to Premium by **2026-10-01**. So for the course, **assume Premium pricing.**

**How fast does $200 burn?** Cheapest viable interactive config = **single-node `Standard_DS3_v2`** (4 vCPU, 14 GiB) = **0.75 DBU/hr** (all-purpose, no Photon):

```
DBU cost : 0.75 DBU/hr × $0.55/DBU ≈ $0.41/hr
VM  cost : Standard_DS3_v2 Linux on-demand    ≈ $0.29/hr   🔴 (region not pinned exactly on aggregators;
                                                              Databricks bills VMs at a small premium)
─────────────────────────────────────────────
Single-node all-purpose total ≈ ~$0.70/hr
```

- **~$0.70/hr ⇒ the $200 credit lasts ≈ 280 hours (~12 days of nonstop run, or ~50–90 sessions of a few hours).** Plenty for a course **only if you auto-terminate and delete** — an idle cluster left running overnight burns ~$17/night.
- 🔴 **Exact $/hr varies by region and changes over time.** Pin your region (e.g. East US / East US 2 / West US 2), open the [Azure pricing calculator], and confirm before the lab. Treat $0.70/hr as a planning estimate, not a quote.

**Cheapest viable LEARNING config:**
- **Single Node** cluster (driver only, no workers) — `spark.databricks.cluster.profile=singleNode`.
- Smallest general-purpose VM: **`Standard_DS3_v2`** (or `Standard_F4s`/`Standard_DS4_v2` if quota dictates; F-series can be cheaper per vCPU but D-series is the default minimum many regions allow).
- **Auto-terminate after 10–20 min** of inactivity (default is 120 min — lower it!).
- **Premium tier** (or **Trial** for the 14-day free-DBU window — but remember VMs still bill).
- **Photon OFF** (Photon raises DBU/hr).
- **No autoscaling / 0 workers.**

## A.3 — 🔴🔴 COST-SAFETY CHECKLIST (most important deliverable) 🔴🔴

> Do these in order. The single biggest risk is **upgrading to pay-as-you-go (required to run a classic cluster) and then leaving a cluster or VM running.** Once you upgrade, the $200 spending-limit safety net is GONE.

**BEFORE you start**
- [ ] **Sign up for the free account** — confirm the **$200 credit** and **spending limit = $200** are shown in *Cost Management + Billing → your subscription*. On a fresh free account you are double-protected (no auto-charge + spending limit).
- [ ] **Set a Budget + cost alerts** (this is notification-only but essential): *Cost Management + Billing → Cost Management → Budgets → Add*. Scope = your subscription. Amount = e.g. **$50**. Add **alert thresholds at 50% / 80% / 100%** (use *Forecasted* + *Actual*) emailing yourself. Note: **budgets do NOT stop resources** — they only warn.
- [ ] **Decide your path.** For pure learning at **$0 risk, use Databricks Free Edition (A.4) and skip the upgrade entirely.** Only upgrade to pay-as-you-go if you specifically want the real "Azure Databricks" experience (classic clusters / ADLS).

**IF you upgrade to pay-as-you-go to run a real Azure Databricks cluster** (required — see A.5):
- [ ] Understand the trade-off: upgrading **removes the $200 spending limit** and **enables real charges** past your remaining credit. The budget alert is now your only automatic warning. Keep usage tiny.
- [ ] **Auto-terminate ON, set to 10–20 min.** Never leave it at 120 min.
- [ ] **Single Node + smallest VM + Photon OFF + 0 workers.**
- [ ] **Terminate the cluster the moment you finish** (don't just close the browser — click **Terminate**). Even "terminated" is fine ($0 compute when stopped); the danger is forgetting a *running* one.
- [ ] **Check the MANAGED resource group** for stray VMs: workspace creation makes a **managed resource group** (named like `databricks-rg-<workspace>-<hash>`) that holds the **cluster VMs, managed disks, NSGs, and a DBFS storage account**. After terminating, confirm in the portal that no VMs there are *Running*.

**WHEN DONE (teardown — do all of these):**
- [ ] **Terminate all clusters / SQL warehouses.**
- [ ] **Delete the Databricks workspace.** Deleting it cleans up the managed RG's **VMs, disks, and networking immediately**. ⚠️ The **DBFS storage account and the Databricks access connector can be RETAINED** unless you force-delete — so afterward **open the managed resource group and confirm it's empty; manually delete any leftover storage account / access connector.** (CLI: `az databricks workspace delete --resource-group <rg> --name <ws> --force-deletion`.)
- [ ] **Delete your own resource group(s)** — the one holding the workspace, plus any **ADLS Gen2 storage account** you created (idle storage still bills a few cents/GB-month, and accumulated data adds up).
- [ ] **Verify with Cost Management → Cost analysis** that daily cost has dropped to ~$0 over the next 1–2 days (Azure cost data lags ~8–24h).
- [ ] **If you fully stop:** consider keeping the **spending limit ON** (don't remove it), or **cancel the subscription** entirely if you're done with Azure.

**Habits that prevent surprise bills:**
- Never leave a cluster/warehouse running overnight (~$17/night for the small single node).
- Storage (ADLS Gen2, DBFS) keeps billing even with all clusters off — delete it when finished.
- Keep one region; co-locate storage + workspace to avoid egress charges.
- Re-check the *Cost analysis* blade at the start of every session.

## A.4 — Databricks **Free Edition** (2025) — the safe $0 alternative

| Question | Answer (from learn.microsoft.com Free-Edition docs) |
|---|---|
| What is it? | A **no-cost version of Databricks** for "students, educators, hobbyists, and anyone interested in learning or experimenting with data and AI." **Launched June 2025; replaced the legacy Community Edition (retired 2025).** |
| Genuinely free forever? | **Yes — no cost, no credit card. Access does not expire** (but inactive accounts may be deactivated after prolonged inactivity). |
| Sign up | At the **Databricks Free Edition signup page** (login.databricks.com) — Google / Microsoft / email OTP. Databricks creates a serverless workspace for you. **Not tied to an Azure subscription.** |
| Compute | **Serverless-only**, quota-limited. No custom clusters, **no GPUs**, outbound internet restricted to trusted domains. SQL warehouse limited to one `2X-Small`. Jobs: max 5 concurrent tasks. Exceed the fair-use quota → compute pauses for the rest of the day (data/settings preserved). |
| Features | Python + SQL, notebooks, dashboards (Genie), Lakeflow pipelines, model serving (limited), Unity Catalog, default storage. **No R/Scala**, no SSO/SCIM, **no SLA/support**, **non-commercial use only**, 1 workspace + 1 metastore. |
| Recommend? | **YES — as the primary zero-cost hands-on surface.** Caveat for the course: it is **Databricks-hosted, NOT "Azure Databricks."** It teaches ~95% of the same skills (Spark, Delta, SQL, notebooks, Unity Catalog) with **zero billing risk**. Use it for most labs; do the real Azure workspace once (A.5) for the cloud-portal/ADLS experience. |

> **Three distinct "free Databricks" things — keep them straight:**
> 1. **Databricks Free Edition** (2025) — Databricks-hosted, serverless, **free forever**, the $0 recommendation.
> 2. **Azure Databricks 14-day Trial tier** — waives **DBUs only for 14 days**; **Azure VMs still bill** to your subscription. Not "free."
> 3. **Community Edition** — **deprecated/retired in 2025**; migrate to Free Edition.

## A.5 — The actual hands-on (real Azure Databricks)

### Prerequisite (the catch): upgrade the free account first
Microsoft's official doc is explicit: *"You must have an Azure subscription that isn't a **Free Trial Subscription**. If you have a free account: (1) change your subscription to **pay-as-you-go**, (2) **remove the spending limit**, (3) **request a quota increase for vCPUs** in your region."* A Free-Trial subscription has **0 vCPU quota and can't raise it**, so classic clusters won't start. **This re-enables charges past your remaining credit — so A.3 is mandatory.**

To create the workspace you also need **Contributor or Owner** at the subscription level.

### (a) Create an Azure Databricks workspace
1. Azure portal → **Create a resource → Analytics → Azure Databricks**.
2. Set **Workspace name**, **Subscription**, **Resource group** (create a new one, e.g. `rg-dbx-lab`), **Location** (pick one region, e.g. *East US* or *West US 2*), **Pricing Tier = Trial** (14-day free DBUs) *or* **Premium**.
3. **Review + Create → Create** (a few minutes). A **managed resource group** is auto-created for the workspace's VMs/disks/NSG/DBFS storage. Launch the workspace.

### (b) Create a small auto-terminating cluster
1. In the workspace: **Compute → Create compute**.
2. **Single node**, **Access mode** standard, latest LTS runtime.
3. **Worker/Driver type = `Standard_DS3_v2`** (smallest general-purpose; pick smaller if your region allows).
4. **Auto-terminate after 15 minutes.** **Photon OFF.** Create.

### (c) Use ADLS Gen2 (recommended: Unity Catalog external location)
1. **Create the storage account:** portal → Storage account → **enable Hierarchical namespace** (this makes it **ADLS Gen2**), same region as the workspace; create a container (e.g. `lake`).
2. **Create an Access Connector for Azure Databricks** (first-party resource with a managed identity), same region.
3. On the storage account → **Access Control (IAM)** → assign the connector's managed identity the **Storage Blob Data Contributor** role.
4. In Databricks → **Catalog → Create a credential** (type *Azure Managed Identity*, paste the **Access Connector resource ID**) → then **Create an external location** with URL:
   ```
   abfss://lake@<storageaccount>.dfs.core.windows.net/
   ```
   *(format: `abfss://<container>@<storage-account>.dfs.core.windows.net/<path>`)*

   Or via SQL:
   ```sql
   CREATE EXTERNAL LOCATION `lake_ext`
   URL 'abfss://lake@<storageaccount>.dfs.core.windows.net/'
   WITH (STORAGE CREDENTIAL `my_adls_cred`);
   ```
   **Alternative (quick & dirty, not for production):** set the storage **account access key** in the Spark config and read `abfss://…` directly — full-access key, avoid outside a throwaway lab.

### (d) Run a PySpark / Delta notebook reading+writing ADLS
```python
base = "abfss://lake@<storageaccount>.dfs.core.windows.net"

# READ the course e-commerce CSVs (upload them to the container first)
orders = (spark.read.format("csv")
          .option("header", "true").option("inferSchema", "true")
          .load(f"{base}/raw/orders.csv"))

# WRITE Delta (Databricks-native lakehouse format)
(orders.write.format("delta").mode("overwrite")
       .save(f"{base}/bronze/orders"))

spark.read.format("delta").load(f"{base}/bronze/orders").show(5)
```
> **Format choice:** Databricks is **Delta Lake-native** — use Delta for the labs. **Iceberg** is possible (via Unity Catalog managed Iceberg / UniForm) but adds setup a beginner doesn't need — mention it as "advanced/optional," default to Delta.

### Local → Azure mapping (for the course)
| Local (course) | Azure equivalent |
|---|---|
| **MinIO (S3A)** | **ADLS Gen2** (`abfss://`) — or Azure Blob |
| **Spark standalone cluster** | **Azure Databricks** (managed Spark) — or **Databricks Free Edition** for $0 |
| **Postgres `dwh`** | **Azure SQL Database** / **Azure Synapse / Fabric Warehouse** (or keep Postgres → **Azure Database for PostgreSQL**) |
| **Airflow (Astro)** | **Azure Data Factory** (managed orchestration) — or **Databricks Lakeflow Jobs** |

---

# PART B — dbt for a 1-week module

## B.6 — dbt fundamentals (2025–2026)

- **dbt Core version:** **1.11.x is current stable** (1.11.11, May 2026); **1.10.x is still supported** (1.10.x released June 2025). *(2.0 / 1.12 exist only as pre-releases.)* For a course, **pin to 1.10 or 1.11**. Requires **Python ≥ 3.10**.
- **Adapter decoupling (since dbt Core 1.8):** `dbt-core` and adapters install **separately** — installing an adapter no longer drags in/overwrites `dbt-core`.
  ```bash
  python -m pip install dbt-core dbt-postgres     # course LOCAL Postgres warehouse
  # for the Azure option instead:
  python -m pip install dbt-core dbt-databricks
  ```
- **Project anatomy:**
  - `dbt_project.yml` — project config (name, model paths, default materializations).
  - `profiles.yml` — **connection** (lives in `~/.dbt/`, not in the repo — keep secrets out of git).
  - `models/` — SQL `SELECT`s; layered **staging → (intermediate) → marts**.
  - `models/**/sources.yml` — declares raw tables via `source()`.
  - `models/**/schema.yml` — model docs + **tests**.
- **`source()` vs `ref()`:** `source('ecom','orders')` points at a **raw** table; `ref('stg_orders')` points at another **dbt model** and builds the DAG / run order.
- **Materializations:** `view` (default, cheap, always fresh) · `table` (precomputed, fast reads) · `incremental` (append/merge new rows only) · `ephemeral` (inlined CTE).
- **Built-in (generic) tests:** `not_null`, `unique`, `accepted_values`, `relationships` (FK).
- **Commands:** `dbt run` (build models) · `dbt test` (run tests) · `dbt build` (run + test + seed + snapshot in DAG order) · `dbt docs generate && dbt docs serve` (docs site + lineage).

### Minimal runnable example (against the course's Postgres `dwh`)

> Uses the **real course e-commerce tables** (`customers, products, orders, order_items`) and is designed to reproduce the course's published self-check: **mart `revenue_by_month_category` = 95 rows (19 months × 5 categories), completed orders only, total revenue = 29,614,586,702,600 VND.** *(Stated as the expected self-check value — not executed here.)*
>
> Assumes the raw CSVs have been loaded into Postgres schema `raw` (e.g. via the course's load step / `COPY`).

**`~/.dbt/profiles.yml`** (matches the course `docker/.env`: user `deuser`, pass `depass`, db `dwh`, port 5432):
```yaml
ecom:
  target: dev
  outputs:
    dev:
      type: postgres
      host: localhost
      port: 5432
      user: deuser
      password: depass
      dbname: dwh
      schema: analytics      # dbt builds models into this schema
      threads: 4
```

**`dbt_project.yml`:**
```yaml
name: ecom
version: '1.0.0'
profile: ecom
model-paths: ["models"]

models:
  ecom:
    staging:
      +materialized: view
    marts:
      +materialized: table
```

**`models/staging/sources.yml`** (declare the raw tables):
```yaml
version: 2
sources:
  - name: ecom            # referenced as source('ecom', '<table>')
    schema: raw           # raw CSVs loaded here
    tables:
      - name: orders
      - name: order_items
      - name: products
      - name: customers
```

**`models/staging/stg_orders.sql`** (clean + type a raw table):
```sql
select
    cast(order_id as bigint)        as order_id,
    cast(customer_id as bigint)     as customer_id,
    cast(order_date as date)        as order_date,
    order_status,
    payment_method,
    ship_city
from {{ source('ecom', 'orders') }}
```

**`models/staging/stg_order_items.sql`:**
```sql
select
    cast(order_item_id as bigint)     as order_item_id,
    cast(order_id as bigint)          as order_id,
    cast(product_id as bigint)        as product_id,
    cast(quantity as int)             as quantity,
    cast(unit_price as numeric(14,2)) as unit_price,
    cast(discount  as numeric(5,2))   as discount,
    -- line revenue net of discount
    cast(quantity as int) * cast(unit_price as numeric(14,2)) * (1 - cast(discount as numeric(5,2))) as line_revenue
from {{ source('ecom', 'order_items') }}
```

**`models/staging/stg_products.sql`:**
```sql
select
    cast(product_id as bigint) as product_id,
    product_name,
    category,
    subcategory,
    cast(unit_price as numeric(14,2)) as unit_price
from {{ source('ecom', 'products') }}
```

**`models/marts/revenue_by_month_category.sql`** (the mart — completed orders only):
```sql
with oi as (
    select * from {{ ref('stg_order_items') }}
),
o as (
    select * from {{ ref('stg_orders') }} where order_status = 'completed'
),
p as (
    select * from {{ ref('stg_products') }}
)
select
    to_char(o.order_date, 'YYYY-MM') as order_month,   -- matches course ETL: date_format(order_date,'yyyy-MM')
    p.category,
    round(sum(oi.line_revenue), 0)   as revenue
from o
join oi on oi.order_id   = o.order_id
join p  on p.product_id  = oi.product_id
group by 1, 2
order by 1, 2
-- Verified against course ETL (docker/jobs/etl_ecommerce.py): same formula
--   revenue = quantity * unit_price * (1 - discount), order_items.unit_price,
--   completed orders only, grouped by yyyy-MM month x category.
-- expected per course self-check: 95 rows (19 months x 5 categories),
-- SUM(revenue) = 29,614,586,702,600 VND
```

**`models/marts/schema.yml`** (docs + built-in tests):
```yaml
version: 2
models:
  - name: revenue_by_month_category
    description: "Monthly revenue by product category, completed orders only."
    columns:
      - name: order_month
        tests: [not_null]
      - name: category
        description: "Product category."
        tests:
          - not_null
          - accepted_values:
              values: ['Electronics', 'Home', 'Fashion', 'Books', 'Sports']
      - name: revenue
        tests: [not_null]

  - name: stg_orders
    columns:
      - name: order_id
        tests: [unique, not_null]
      - name: order_status
        tests:
          - accepted_values:
              values: ['completed', 'cancelled', 'returned']

  - name: stg_order_items
    columns:
      - name: order_item_id
        tests: [unique, not_null]
      - name: order_id
        description: "FK to stg_orders."
        tests:
          - relationships:
              to: ref('stg_orders')
              field: order_id
```

**Run it:**
```bash
dbt debug          # verify the Postgres connection
dbt build          # run staging + marts AND all tests, in DAG order
dbt docs generate && dbt docs serve   # browse models + lineage graph
```

> **dbt vs the course's existing PySpark DQ assertions (Week 7):** dbt's `schema.yml` tests are the declarative, SQL-warehouse-native equivalent of the PySpark assertions — a natural Month-3 upgrade. (The five categories in `accepted_values` come straight from the course's `generate_big_data.py` CATALOG.)

---

# Sources

**Part A — Azure free account & cost safety**
- Avoid charges with your Azure free account — https://learn.microsoft.com/en-us/azure/cost-management-billing/manage/avoid-charges-free-account
- Azure spending limit — https://learn.microsoft.com/en-us/azure/cost-management-billing/manage/spending-limit
- Create your Azure free account / Pay As You Go — https://azure.microsoft.com/en-us/pricing/purchase-options/azure-account
- Explore free Azure services — https://azure.microsoft.com/en-us/pricing/free-services
- Tutorial: create and manage budgets — https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/tutorial-acm-create-budgets
- Monitor usage and spending with cost alerts — https://learn.microsoft.com/en-us/azure/cost-management-billing/costs/cost-mgt-alerts-monitor-usage-spending

**Part A — Azure Databricks pricing, free trial, workspace, ADLS, managed RG**
- Azure Databricks pricing — https://azure.microsoft.com/en-us/pricing/details/databricks/
- Databricks pricing guide 2026 (DBU rates) — Flexera — https://www.flexera.com/blog/finops/databricks-pricing-guide/
- Azure Databricks pricing/cost 2026 — Lucent Innovation — https://www.lucentinnovation.com/resources/it-insights/azure-databricks-pricing
- How Databricks pricing works (dual billing) — CloudZero — https://www.cloudzero.com/blog/databricks-pricing/
- Sign up for Azure Databricks for free (free trial; "not a Free Trial Subscription") — https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-trial
- Q&A: 14-day trial without infra costs ($50/10 days; VMs still bill) — https://learn.microsoft.com/en-us/answers/questions/1160407/how-can-one-use-the-14-day-free-trial-of-azure-dat
- Q&A: free account cannot create cluster (quota/spending limit) — https://learn.microsoft.com/en-us/answers/questions/5847952/i-am-using-free-azure-account-and-cannot-create-cl
- Connect to ADLS Gen2 external location (abfss, managed identity) — https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/external-locations-adls
- Delete a workspace (managed RG cleanup, force-deletion) — https://learn.microsoft.com/en-us/azure/databricks/admin/workspace/delete-workspace
- DS3 v2 specs & pricing — Vantage Instances — https://instances.vantage.sh/azure/vm/ds3-v2
- Azure Linux VM pricing — https://azure.microsoft.com/en-us/pricing/details/virtual-machines/linux/

**Part A — Databricks Free Edition**
- Sign up for Databricks Free Edition — https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-edition
- Databricks Free Edition limitations — https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-edition-limitations

**Part B — dbt**
- Upgrading to v1.10 — https://docs.getdbt.com/docs/dbt-versions/core-upgrade/upgrading-to-v1.10
- dbt-core on PyPI (1.11.x stable / 1.10.x) — https://pypi.org/project/dbt-core/
- Install dbt with pip (adapter decoupling 1.8+) — https://docs.getdbt.com/docs/core/pip-install
- Connect Postgres to dbt Core (profiles.yml) — https://docs.getdbt.com/docs/local/connect-data-platform/postgres-setup
- Databricks setup for dbt (dbt-databricks) — https://docs.getdbt.com/docs/local/connect-data-platform/databricks-setup
- dbt-databricks adapter (GitHub) — https://github.com/databricks/dbt-databricks
- How we structure our dbt projects — https://docs.getdbt.com/best-practices/how-we-structure/1-guide-overview

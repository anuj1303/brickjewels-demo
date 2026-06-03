# 💎 BrickJewels — one-line Databricks demo installer

`brickjewels` packages the entire **BrickJewels** AI jewelry-commerce demo into a
single `pip`-installable package, à la [dbdemos](https://www.dbdemos.ai/). One call
provisions the whole stack into your workspace from pre-baked real data.

```python
%pip install brickjewels
dbutils.library.restartPython()

import brickjewels
brickjewels.install('brickjewels', catalog='my_catalog')
```

Locally with a CLI profile:

```bash
pip install brickjewels
python -c "import brickjewels; brickjewels.install('brickjewels', profile='AnujLathi', catalog='anuj_vm_workspace_catalog')"
```

## What gets installed

| # | Asset | Detail |
|---|-------|--------|
| 1 | **UC data layer** | schema + volume, `enriched_jewelry_products` (~236 LLM-enriched products) + `jewelry_embeddings` + ~236 product images |
| 2 | **Vector Search** | `brickjewels-vs` endpoint + `jewelry_embeddings_index` (DELTA_SYNC, 1024-dim) for semantic & image search |
| 3 | **Genie Space** | natural-language analytics over the product catalog |
| 4 | **AI/BI dashboard** | catalog & sales analytics, published |
| 5 | **Lakebase (Postgres)** | `brickjewels-orders` instance + `brickjewels` db: orders, users, nudges, live metal prices, dynamic product prices — **seeded with data** |
| 6 | **App** | React + FastAPI storefront + admin analytics (Databricks App) |
| 7 | **Background jobs** | **Metals Refresh** + **Nudge Emails** — created **PAUSED** (stopped, not triggered) |

### ⏸ The two pipelines are installed PAUSED

Per design, the **Metals Refresh Pipeline** and **Nudge Emails Pipeline** jobs are
created with their schedule `pause_status = PAUSED`. They will **not** run on a
trigger. The demo works out of the box because metal prices and product prices are
**seeded** into Lakebase. When you want a live refresh, either:

- trigger them manually from the **admin app** (Run now), or
- unpause the schedule in the Jobs UI.

> The two job notebooks read Service-Principal credentials and (for emails) Gmail
> OAuth from a Databricks secret scope `brickjewels`. These secrets are **not**
> created by the installer — set them before unpausing if you want the jobs to run.

## Options

```python
brickjewels.install(
    'brickjewels',
    catalog='my_catalog',          # required on non-Free-Edition workspaces
    schema='brickjewels',          # default
    warehouse_id=None,             # default: first running/available
    install_app=True,
    install_lakebase=True,         # provision Lakebase + seed
    install_jobs=True,             # create the two PAUSED jobs
    install_vector_search=True,
    profile='AnujLathi',           # only when running locally
)
```

## Rebuilding the package data (maintainers)

The packaged `data/`, `dashboards/` and Lakebase schema are exported from the live
reference build. To refresh them:

```bash
python scripts/export_live_assets.py --profile AnujLathi \
    --catalog anuj_vm_workspace_catalog --schema caratlane_jewelry
python -m build           # produces dist/brickjewels-*.whl
```

## Reference build

- Workspace: AWS FE VM (`fe-vm-anuj-vm-workspace`)
- Source catalog/schema: `anuj_vm_workspace_catalog.caratlane_jewelry`
- App: `tanishq-jewelry-demo` (UI name **BrickJewels**)

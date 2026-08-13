# Lithia Variable Calculator App

A two-page Databricks App with **fully native authentication** — every user acts under their own credentials (no shared service account, no hardcoded PATs). Visually patterned after the `Merchant-View-Lakebase` demo (clean white cards on a slate canvas, navy primary, Inter / Barlow / JetBrains Mono).

## What it does

| Page | Purpose |
| --- | --- |
| **Pipeline Trigger** | Pick a Unity Catalog volume (catalog → schema → volume), submit, then pick one of the DLT pipelines you authored and run it (incremental or full refresh). |
| **Lakebase Worksheet** | Connect to the bound Lakebase database (using the user's OAuth identity as the Postgres login), browse schemas / tables / columns / rows, add selected rows to a **final worksheet**, and **download it as a PDF**. |

## Native authentication

There is no `DATABRICKS_TOKEN` in this app's source or config. Two paths exist:

1. **User on-behalf-of (OBO)** — preferred. Databricks Apps forwards the signed-in user's OAuth token in `X-Forwarded-Access-Token` on every request. The backend uses **that** token for every Databricks API call (catalogs, schemas, volumes, files, pipelines, pipeline runs) and as the Postgres password for Lakebase. Every action runs under the calling user's permissions.
2. **App service principal (M2M)** — used only for fallback paths (a clearly labelled `/api/health` probe). Auto-injected by Databricks Apps via `DATABRICKS_CLIENT_ID` + `DATABRICKS_CLIENT_SECRET`.

Scopes needed (set them in the Databricks UI under **Apps → this app → Edit → User authorization**, *not* in `app.yaml`):

| Scope | Used by |
| --- | --- |
| `sql` | Lakebase Postgres queries on page 2 |
| `files.files` | Listing files inside a Unity Catalog volume |
| `iam.access-control:read` *(default)* | Identity resolution |
| `iam.current-user:read` *(default)* | `whoami` + `creator_user_name` filter |

For listing catalogs/schemas/volumes and starting pipelines under the user's identity, the simplest setup is to pick **All APIs** in the UI — the platform downscopes the forwarded token to whatever the user is actually allowed to do.

## File layout

```
Lithia-Variable-Calculator-App/
├── app.yaml              # Databricks Apps config + per-user scopes
├── requirements.txt      # Python deps (FastAPI, psycopg, reportlab, httpx, …)
├── app.py                # FastAPI backend (all auth + endpoints + PDF)
├── README.md
└── static/
    ├── index.html        # SPA shell (Tailwind CDN, two pages, top nav)
    ├── css/app.css       # Component classes (cards, chips, pills, toasts)
    └── js/app.js         # Vanilla JS — routing, state, fetch, render
```

## Deploying to Databricks Apps

0. **(One-time, admin only)** Enable the *On-Behalf-Of User Authorization* preview: Workspace **Settings → Previews**. Without this flip, the UI won't let you add the `sql`/`files.files` scopes.
1. **Create an empty app** in Databricks UI → Apps → **Create app**.
2. **Upload this folder** as the app's source (or `git`-sync it).
3. **Add user authorization scopes** (Apps UI → this app → *Edit* → *User authorization* → *Add scope*): pick **All APIs** for the simplest setup, or the granular `sql` + `files.files` if your workspace prefers least-privilege. The defaults (`iam.access-control:read` + `iam.current-user:read`) are added automatically.
4. **Bind a Lakebase database** (Apps UI → this app → *Resources* → Add resource → *Database*). This step is what enables page 2:
   - It auto-injects `PGHOST`, `PGPORT`, `PGDATABASE`, `PGSSLMODE` into the app's environment.
   - It creates a Postgres role for the app's service principal (so the SP can also list metadata).
   - For per-user Lakebase access, each end-user must have been granted a Postgres role on the same instance (Databricks UI → Lakebase → Roles → add user → grant `USAGE` on the schemas you want to expose).
5. **Deploy**. After deploy, open the app — the top-right badge should read **"Native auth — user identity"** and the Lakebase pill should read **"binding ready"**.

If a user has no Postgres role on Lakebase yet, the connection card on page 2 will print a precise error (`28P01 password authentication failed for role <user-email>`) along with a one-line fix.

## Local development

```bash
cd Lithia-Variable-Calculator-App
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Local-dev auth: a PAT for the user you want to act as.
export DATABRICKS_HOST="https://<your-workspace>.cloud.databricks.com"
export DATABRICKS_TOKEN="<your_personal_access_token>"

# (Optional) point at a real Lakebase binding for page 2:
export PGHOST="<your-lakebase>.database.cloud.databricks.com"
export PGPORT="5432"
export PGDATABASE="databricks_postgres"
export PGSSLMODE="require"
export X_FORWARDED_EMAIL="you@example.com"  # used as PG role

python -m uvicorn app:app --reload --port 8000
# open http://localhost:8000
```

The local dev fallback uses `DATABRICKS_TOKEN` only when `X-Forwarded-Access-Token` is absent. In Databricks Apps the platform always sets the forwarded header, so the PAT is never consulted in production.

## Endpoint summary

All endpoints return JSON unless otherwise noted.

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/api/health` | Auth state, Lakebase binding state, guidance |
| GET | `/api/sql/warehouses` | SQL warehouses visible to the caller |
| GET | `/api/sql/catalogs?warehouse_id=…` | `SHOW CATALOGS` on the chosen warehouse |
| GET | `/api/sql/schemas?warehouse_id=…&catalog=…` | `SHOW SCHEMAS IN <catalog>` |
| GET | `/api/sql/tables?warehouse_id=…&catalog=…&schema=…` | `SHOW TABLES IN <catalog>.<schema>` (augmented with `table_type` from `information_schema.tables` when readable) |
| GET | `/api/sql/table/preview?warehouse_id=…&table_full_name=…&limit=` | `SELECT * FROM <catalog>.<schema>.<table> LIMIT N` |
| GET | `/api/pipelines/list` | **All** DLT pipelines visible to the caller |
| POST | `/api/pipelines/run` | Start a pipeline update (body: `{pipelineId, volume?, fullRefresh?}`) |
| GET | `/api/lakebase/health` | Binding state |
| GET | `/api/lakebase/connect` | Open + probe a Postgres connection |
| GET | `/api/lakebase/schemas` | Lakebase schemas with table counts |
| GET | `/api/lakebase/tables?schema=…` | Tables in a schema with row estimate + size |
| GET | `/api/lakebase/columns?schema=…&table=…` | Column metadata |
| GET | `/api/lakebase/rows?schema=…&table=…&limit=&offset=` | Up to `limit` rows |
| POST | `/api/pdf` | Render `{title, subtitle, columns, rows, meta?}` as a downloadable PDF |

## Why two top-level nav items, not three or four?

The user requirement is two pages — the top nav reflects that. Each page is its own `<section>` swapped in/out via `goto(route)` (state.route is the only routing state).

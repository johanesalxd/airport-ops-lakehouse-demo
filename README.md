# Airport Operations Lakehouse — Governed Turnkey Sandbox (`airport-ops-lakehouse-demo`)

An end-to-end, customer-deployable Google Cloud Lakehouse demonstration platform combining **BigLake Managed Iceberg**, **Dataform** medallion pipelines, **Knowledge Catalog** profiling & Auto Data Quality, **Analytics Hub** data sharing, fine-grained **RLS/CLS** governance, **BigQuery Enterprise autoscale slots**, **BigQuery DataFrames (`bigframes`)**, **Colab Enterprise**, and zero-JVM **Serverless Spark Connect** — with fail-closed cost guardrails and stateless `$0.00/hr` teardown.

---

## 4-Command Quickstart

```bash
export PROJECT_ID="your-sandbox-project-id"
export REGION="us-central1"

# 1. Inspect ADC, billing, APIs, and Org Policy posture (no mutations)
uv run python scripts/sandbox_cli.py preflight --project "$PROJECT_ID" --region "$REGION"

# 2. Provision VPC/PGA, GCS, BQ datasets/connections, Iceberg/Dataform medallion,
#    Knowledge Catalog scans, Analytics Hub link, and Enterprise governance guardrails
uv run python scripts/sandbox_cli.py up --project "$PROJECT_ID" --region "$REGION"

# 3. Grant a time-boxed least-privilege tester + run live governance & compute demos
uv run python scripts/sandbox_cli.py grant-tester \
  --project "$PROJECT_ID" --member "user@example.com" --days 7 --rls-role sales
uv run --extra demos python scripts/sandbox_cli.py demo all \
  --project "$PROJECT_ID" --region "$REGION"

# 4. Tear down all sandbox resources cleanly and prove $0.00/hr zero-cost idle state
uv run python scripts/sandbox_cli.py down \
  --project "$PROJECT_ID" --region "$REGION" --confirm "$PROJECT_ID"
uv run python scripts/sandbox_cli.py verify \
  --project "$PROJECT_ID" --region "$REGION" --zero-cost
```

---

## `$0.00/hr` Idle Cost Design

| Component | Configuration When Provisioned | Idle Cost | Cleanup on `down` |
|---|---|---|---|
| BigQuery Enterprise Reservation (`sandbox-elt-cap`) | `slotCapacity = 0`, `autoscale.maxSlots = 50` | **`$0.00/hr`** (scales to `0` slots when idle) | Assignment & reservation deleted |
| Override Guardrail & Daily Cap | `DENY_OVERRIDE_TO_NONE` + `QueryUsagePerDay = 1 TiB` | **`$0.00/hr`** | Option cleared to `NULL`, override removed |
| Sandbox Network (`sandbox-vpc` / `sandbox-pga-<region>`) | Custom VPC + PGA subnet, **no Cloud NAT** | **`$0.00/hr`** | Firewall -> subnet -> VPC deleted |
| Cloud Composer / Pub/Sub Streaming | Opt-in only (`--with-composer`, `--with-streaming`) | **`$0.00/hr`** (off by default) | Deleted when present |
| Colab Enterprise (`airport-ops-sandbox-runtime`) | Private VPC only, EUC enabled, `3600s` idle shutdown | **`$0.00/hr`** when no runtime active | Runtimes & template deleted |
| Serverless Spark Connect | `idle_ttl = 5400s`, `ttl = 9000s`, `sa-spark-sandbox-runner` | **`$0.00/hr`** after idle expiry/stop | Sessions terminated & deleted |
| GCS Buckets (`raw` + `iceberg` Autoclass) | `--soft-delete-duration=0` patched before object purge | **`$0.00/mo`** post-`down` | Soft-delete zeroed, versions purged, buckets deleted |
| Tester Scratch Dataset (`demo_scratch`) | `defaultTableExpirationMs = 604800000` (7 days) | Bounded TTL | Dropped with `deleteContents=true` |

> **Fail-Closed Teardown Guard:** `down` refuses to run unless `--confirm "$PROJECT_ID"` matches `--project` **and** the target project carries the `$0.00` metadata label `sandbox=airport-ops`. The project label is intentionally preserved across `down` so repeated teardown runs remain idempotent while protecting non-sandbox projects.

---

## Capabilities (W1–W11)

| Workstream | Capability | Module / Artifact |
|---|---|---|
| **W1–W2** | Turnkey workspace, ADC/Org Policy preflight (`skipDefaultNetworkCreation`, `allowedPolicyMemberDomains` adaptation) | `scripts/sandbox_cli.py`, `airport_ops_demo/sandbox/preflight.py` |
| **W3** | Enterprise `0->50` autoscale reservation, `DENY_OVERRIDE_TO_NONE`, `QueryUsagePerDay = 1 TiB` dynamic unit override, private Colab template, `w3-probe` fail-closed verifier | `airport_ops_demo/sandbox/governance.py` |
| **W4** | Medallion BigQuery + **BigLake Managed Iceberg** (`airport_bronze.brz_baggage_events`, Parquet + `table_format = 'ICEBERG'`) | `airport-ops-lakehouse-dataform`, `airport_ops_demo/sandbox/infra.py` |
| **W5** | Standalone Dataform REST orchestration (`turnkey-sandbox` workspace, 0-PAT HTTPS clone or `--dataform-dir`, 9 sequential tags) | `airport_ops_demo/sandbox/dataform_runner.py` |
| **W6** | **Knowledge Catalog** profiling, documentation & Auto Data Quality (`9` publish pointers on core gold facts; `28` `no-missing-load-scan` violations in `airport_governance.dq_scan_results`) | `scripts/generate_data_insights.py`, `scripts/generate_data_quality.py` |
| **W7** | Analytics Hub same-project / cross-project sharing (`partner_exchange` / `airport_ops_daily` -> `bu_consumer_ops`) | `scripts/setup_analytics_hub.py`, `scripts/subscribe_analytics_hub.py` |
| **W8** | Time-boxed IAM (`version: 3`, `?accessPolicyVersion=3`, custom role `airportSandboxJobLister`), RLS + CLS (`staff_directory`) | `airport_ops_demo/sandbox/iam_testers.py` |
| **W9** | Compute & billing boundary demos: BigFrames partial ordering vs Spark stored proc, zero-JVM Spark Connect, SQL slot attribution & physical compression | `demos/billing_boundary.py`, `demos/spark_connect.py`, `demos/sql/*.sql` |
| **W10** | Colab Enterprise starter notebook covering reservation probes, RLS/CLS, `bigframes`, and `ManagedSparkSession` | `notebooks/sandbox_starter.ipynb` |
| **W11** | 14-step stateless teardown + `--zero-cost` audit | `airport_ops_demo/sandbox/teardown.py` |

---

## Companion Benchmark Repository Interoperability (`lakehouse-compute-benchmark`)

When running the companion **`lakehouse-compute-benchmark`** repository against an already-provisioned sandbox, reuse the sandbox VPC, Private Google Access subnet, and BigQuery Enterprise reservation directly:

```bash
uv run python <lakehouse-compute-benchmark-runner> \
  --project "$PROJECT_ID" \
  --region "$REGION" \
  --network sandbox-vpc \
  --subnet "sandbox-pga-${REGION}" \
  --reuse-reservation sandbox-elt-cap
```

---

## Developer Verification & Repository Hygiene

```bash
# Run unit tests
uv run --extra dev pytest tests/

# Lint Python modules & demos
uv run --extra dev ruff check airport_ops_demo demos tests

# Verify zero confidential/personal identifiers across tracked files
bash scripts/check_identifiers.sh
```

---

## CI/CD

GitHub Actions (`.github/workflows/ci.yml`) runs on every pull request and push to `main`:

- **Lint & Tests (`uv run ruff check .` + `uv run pytest`):** Validates Python modules, demos, sandbox guardrails, and offline Cloud Composer DAG integrity (`tests/test_dag_integrity.py`, verifying syntax, defaults, task uniqueness, and medallion Dataform stage order).
- **Identifier Hygiene (`bash scripts/check_identifiers.sh`):** Ensures zero internal or private identifiers are committed.
- **Transformation Gate (companion repo):** `airport-ops-lakehouse-dataform` runs SQLX graph compilation (`dataform compile`) and, when WIF variables are configured, mocked-input SQLX unit tests (`dataform test`) plus a BigQuery PR schema dry-run (`dataform run --dry-run`).

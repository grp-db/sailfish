# Measuring Performance & Cost

How to **prove the value** of two Sailfish tuning decisions with SQL, not vibes:

1. **Liquid clustering** — is data skipping actually pruning files on our access patterns?
2. **Serverless vs classic** — is serverless actually saving the customer money?

Both are answered entirely from SQL: Delta metadata (`DESCRIBE DETAIL` / `DESCRIBE HISTORY`)
and Unity Catalog **system tables** (`system.query.history`, `system.billing.*`).

> **Verify schemas first.** The `system.*` tables are versioned and evolve. Run
> `DESCRIBE system.query.history` / `DESCRIBE system.billing.usage` in the target
> workspace before trusting the column names below — some fields have moved between
> top-level and nested structs across releases.
>
> **System schemas must be enabled.** `system.query` and `system.billing` are enabled
> per-metastore by an account admin (Unity Catalog system schemas). If a query errors with
> "table not found", they aren't turned on yet.
>
> **Ingestion lag.** System-table rows land minutes after the event — don't query
> immediately after running a test.

---

## Part 1 — Liquid Clustering

Sailfish clusters `[time]` on bronze/silver and `dsl_id, time` on gold (`dsl_id` col 1,
`time` col 2). So the queries that *should* benefit are **time-range scans** and
**`dsl_id` point lookups** — those are the ones to benchmark.

Wall-clock seconds is the business headline but a noisy, misleading primary metric
(cache, warmup, result cache swamp the signal). The metric that actually proves clustering
works is **data skipping: files/bytes pruned**. It's deterministic and cache-independent.

### Step 1 — Confirm the table is clustered

```sql
DESCRIBE DETAIL <catalog>.<schema>.<table>;
```

Check `clusteringColumns` (are the keys what you expect?), `numFiles`, `sizeInBytes`.
Clustering only shows a benefit at scale — a table that fits in a handful of files has
nothing to prune. Test on realistic volume.

### Step 2 — Make sure it's actually clustered (not just declared)

Liquid clustering organizes data on write **and** via `OPTIMIZE`. Run it, then confirm:

```sql
OPTIMIZE <catalog>.<schema>.<table>;   -- liquid clustering: no ZORDER BY, keys come from CLUSTER BY

DESCRIBE HISTORY <catalog>.<schema>.<table>;   -- the OPTIMIZE row's operationMetrics shows files added/removed
```

### Step 3 — Run the test queries with caches disabled

```sql
SET use_cached_result = false;   -- otherwise the 2nd run returns from result cache and tells you nothing

-- Time-range scan (should prune hard on the `time` clustering key)
SELECT count(*) FROM <catalog>.<schema>.<table>
WHERE time BETWEEN '2026-09-01' AND '2026-09-02';

-- Point lookup (gold: should hit ~one file on the `dsl_id` clustering key)
SELECT * FROM <catalog>.<schema>.gold_table WHERE dsl_id = '<some-id>';
```

Run each 5+ times and take the **median**. Keep warehouse size and warm/cold state
identical between the clustered and unclustered runs — the only variable should be clustering.

### Step 4 — Pull the real metrics from `system.query.history`

```sql
SELECT
  statement_id,
  left(statement_text, 80) AS query,
  execution_duration_ms,
  read_files,            -- files actually read
  pruned_files,          -- files SKIPPED by data skipping   ← the clustering signal
  read_bytes,
  read_rows,
  produced_rows,         -- read_rows >> produced_rows without good pruning
  read_io_cache_percent, -- high % means you're measuring cache, not disk scan
  from_result_cache
FROM system.query.history
WHERE statement_text ILIKE '%<catalog>.<schema>.<table>%'
  AND from_result_cache = false
  AND start_time >= current_timestamp() - INTERVAL 1 HOUR
ORDER BY start_time DESC
LIMIT 20;
```

**Before/after, expect `pruned_files` up and `read_files` / `read_bytes` down** on the
time-range and `dsl_id` queries. That's the proof. `execution_duration_ms` is the headline
number to report once the skipping numbers back it up.

### Gotchas

- **Filter on the clustering keys.** A filter on a non-clustered column won't prune —
  don't conclude "clustering doesn't help" from the wrong query.
- **Small tables show nothing.** Need many files / hundreds of MB+ before skipping matters.
- **`EXPLAIN` won't help** — it shows the plan, not runtime pruning counts. Use the
  system table (execution metrics) instead.

---

## Part 2 — Is Serverless Saving Money?

**Don't compare "EC2 cost vs DBU consumption" — that's a category error.**

- **Classic compute** (jobs clusters, classic SQL warehouses): the customer pays **two
  bills** — DBUs to Databricks **and** EC2/EBS/networking to AWS in their own account.
  Databricks never sees that EC2 cost.
- **Serverless**: Databricks runs the compute, so there is **no separate EC2 line** — the
  infra is **baked into the serverless DBU rate**. One all-in number.

So the only valid comparison is **total cost for the same workload**:

```
Classic total    = classic DBU $  +  AWS EC2/EBS/network $
Serverless total = serverless DBU $           (infra already included)
```

The trap: comparing DBU-$ to DBU-$ makes serverless look expensive because its **per-DBU
rate is higher**. That ignores (a) the EC2 the customer no longer pays and (b) that
serverless bills only for actual work — no idle clusters, no over-provisioning, no spin-up
minutes, scale-to-zero, sub-second billing. **Report total $ per unit of work** (per job
run, per GB, per query), never the per-DBU sticker rate.

### DBU dollars — both serverless and classic (`system.billing`)

`system.billing.usage` gives DBU quantities per SKU; join `system.billing.list_prices` for
the dollar rate.

```sql
SELECT
  u.sku_name,
  u.billing_origin_product,                 -- JOBS / INTERACTIVE / SQL / DLT ...
  u.usage_date,
  SUM(u.usage_quantity)                              AS dbus,
  SUM(u.usage_quantity * lp.pricing.default)         AS list_cost_usd
FROM system.billing.usage u
JOIN system.billing.list_prices lp
  ON  u.sku_name   = lp.sku_name
  AND u.usage_unit = lp.usage_unit
  AND u.usage_end_time >= lp.price_start_time
  AND (lp.price_end_time IS NULL OR u.usage_end_time < lp.price_end_time)
WHERE u.usage_date >= current_date() - INTERVAL 30 DAY
GROUP BY ALL
ORDER BY list_cost_usd DESC;
```

- **Serverless vs classic split:** filter/group on `sku_name ILIKE '%SERVERLESS%'`.
- **Attribute to a Sailfish pipeline:** `usage_metadata.dlt_pipeline_id`,
  `usage_metadata.job_id`, or `usage_metadata.warehouse_id`; or use `custom_tags` if the
  pipelines/warehouses are tagged.
- **`pricing.default` is the LIST price, not the customer's negotiated rate.** Fine as a
  consistent yardstick for *relative* serverless-vs-classic comparison; apply the contract
  discount for absolute TCO.

### The EC2 side (classic only) is NOT in Databricks

For classic compute you must add the AWS-side infra cost, which lives in the customer's
**AWS Cost & Usage Report** (attributed to clusters via cluster tags) — it is *not* in any
`system.billing` table. Comparing only DBU-$ **undercounts classic** and makes it look
artificially cheaper than serverless.

### Cleanest proof: same workload, both ways

Run a representative pipeline/query set on classic for a window, then on serverless for an
equivalent window, and compare **total $ for the same work done**:

- Serverless total = serverless DBU $ (from the query above).
- Classic total    = classic DBU $ (query above) + classic EC2/EBS $ (AWS CUR).

Serverless frequently wins on total even at a higher per-DBU rate, because it eliminates
idle and startup waste — but show the number, don't assert it.

---

## Related

- Clustering keys & the `dsl_id` col-1 / `time` col-2 rule → [`../AGENTS.md`](../AGENTS.md)
- Running queries from the CLI / as the SP → [`run_sdp_from_cli.md`](run_sdp_from_cli.md)
- Executing SQL via the Statement Execution API (customer without aitools) →
  [`run_sdp_from_cli.md`](run_sdp_from_cli.md) and [`databrickscfg.template`](databrickscfg.template)

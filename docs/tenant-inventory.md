# Verify every visible tenant

Use this read-only check after copying a quiet historical interval from VictoriaLogs v1.57.0 or Open VLogs into a separate Open VLogs deployment. Choose an interval with known source events. Keep writes, backfills, deletions and retention changes out of that interval throughout verification.

```sh
ovmigrate -verify -tenants all -json \
  -source http://127.0.0.1:9428 -destination http://127.0.0.1:9429 \
  -start 2026-06-01T12:00:00Z -end 2026-06-01T12:10:00Z -window 5m
```

Use [migration reader credentials](migration.md) with unrestricted tenant discovery and full row and field access on **both** endpoints. Confirm independently that the URLs reach the intended deployments. For an Open VLogs source, add `-require-source-scope`. VictoriaLogs can return `source_scope=unmarked`. No comparison can prove the existence or parity of tenants hidden from discovery on both sides, or detect every undeclared filter. Repeated discovery does not provide a snapshot.

The command lists tenants on both endpoints before and after the scan. It checks the union of candidate IDs, preserving each account and project. VictoriaLogs can list a whole day's tenants. Even when a candidate has zero source rows in the exact half-open interval `[start,end)`, the tool checks the destination for that ID. Only tenants with rows inside the interval count toward the respective tenant totals.

Each tenant window compares canonical row fingerprints and duplicate counts, with a separate count query per side. Open VLogs must confirm the tenant, full visibility, completeness and synced storage on both queries. The command uses only tenant listing and query requests. It never flushes, writes events or creates a checkpoint. Large comparisons can spill fingerprints and counts to temporary files.

- Exit **0** means complete and equal.
- Exit **2** means a completed comparison found differences. Check `missing_tenants`, `excess_tenants` and the individual tenant windows. A changed message can produce both a missing and an excess occurrence.
- Exit **1** means verification failed, including empty source data, inconsistent discovery or incomplete reads. Discard any preliminary results.

Limits are 31 days, 8 MiB per discovery response, 65,536 candidate IDs, 100,000 tenant windows and 10 million rows per endpoint across the run. Split large ranges or increase `-window` for too many windows. Tenant remapping, reconciliation and deletion-marker exceptions are unavailable in this mode.

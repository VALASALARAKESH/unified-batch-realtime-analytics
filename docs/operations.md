# Production operations design (not deployed)

## Contract enforcement

Validate schema and required fields at ingestion, compatibility in CI, and quality before publication. Quarantine invalid records with provenance and alert the dataset owner. Preserve the last certified output and flag it stale when its SLA expires. Isolate the affected metric rather than automatically stopping unrelated streams. For missing or invalid financial records block certification; noncritical optional fields can be warned on under a documented policy. Reconcile independently against source manifests/CDC positions; row-count thresholds alone do not establish 99.5% completeness. Define freshness as event or source watermark to serving publication lag, not just job completion.

## Serving and reconciliation

Key by metric ID, definition version, UTC window, grain values and publication revision. Store components, source cutoff, source snapshot ID, contract version, computed_at, publication status, completeness and freshness. Keep provisional and certified data in distinct namespaces. Atomic promotion publishes an immutable manifest and updates a current pointer; do not allow late streaming writes to replace certified history. Redis is a cache, not authority; rebuild from persisted publications and reject older revisions. Reconcile like-for-like cuts and flag missing groups. Alert on unexplained drift with metric-specific thresholds; do not treat a legitimate business change as automatically invalid. Fix logic, source or state issues rather than retraining a model to fix arithmetic. The serving JSON example is illustrative only.

## Change management

PR: owner proposes formula, grain, windows, source contract and tests. Impact analysis maps BI/API/ML dependencies. Require approval from metric owner and affected consumer owners. Run both versions using separate namespaces. Compare with signed-off expected differences; publish catalog docs and sunset dates. Consumers pin version; migrate and verify before changing canonical alias. Keep old history and a rollback pointer as policy allows. Recompute historical results into new versions, never overwrite old versions. ML features need point-in-time joins and availability timestamps, not only event dates.

## Operational reliability

Kafka consumer isolation, schema IDs and compatibility rules; Flink checkpoints and changelog-aware sinks; stable IDs, source revision and replay. Backfill into isolated output, verify reconciliation, then promote. State TTL must respect correction horizons; late updates beyond retained state go to historical batch correction. Independent consumer jobs and durable topics reduce coupling. Alert on lag, watermark delay, invalid input, contract failures, missing groups, drift, cache staleness and failed publications. Define RPO/RTO and test failover. No blanket zero-loss or exactly-once guarantee for external sinks.

## Governance

BI service identities can read certified gold views or governed APIs, not raw data. Provide approved provisional views separately. Analysts may have audited sandbox access for exploration, not certified reporting. Apply least privilege, row-level merchant entitlements, rate limits, audit logs, data minimization and retention policies. Disable or audit custom SQL for certified dashboards. Use service authentication and authorization; API rate limits alone are not a security boundary.

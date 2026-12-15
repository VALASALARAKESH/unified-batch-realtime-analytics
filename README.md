# Unified Batch + Real-Time Analytics Without Duplicated Logic

A portfolio system-design project for consistent payment analytics across batch and streaming workloads. This is a hypothetical payments platform, not Razorpay's internal architecture or a deployed production system.

![Original reference architecture](assets/architecture.png)

## Problem

Thirty or more dashboards, ten or more ML models and five or more external API consumers need consistent definitions for 200+ metrics. A single metric must have a documented grain, population, time window, owner, version and freshness objective. Identical definitions are necessary but insufficient: identical data cutoffs and publication versions are also required.

## Architecture

```mermaid
flowchart LR
    DB[Payments / Users / Merchants DB] --> CDC[Debezium CDC]
    CDC --> K[Kafka]
    E[Payment events / external APIs] --> K
    K --> C[Contract validation]
    C --> Q[Quarantine]
    C --> B[Bronze event history]
    C --> N[Canonical attempts / changelog]
    B --> S[Spark batch]
    N --> F[Flink streaming]
    G[Git metric definitions] --> M[Shared compiler]
    M -. SQL .-> S
    M -. SQL .-> F
    S --> H[Batch candidate gold]
    F --> P[Provisional metric store]
    H --> R[Reconciliation and quality gate]
    P --> R
    R --> A[Certified gold publication]
    A --> API[Metrics API / governed views]
    P --> API
    API --> BI[Dashboards / APIs]
    A --> ML[Versioned ML features]
```

The original reference uses dbt plus a custom cross-engine compiler. dbt MetricFlow provides a semantic query layer; it is not assumed to automatically produce deployable Flink streaming jobs. The local project demonstrates a narrowly scoped compiler that renders a shared ratio expression for both engines. Connector setup, stateful canonicalization and sink publication remain integration work.

| Layer | Proposed technology | Purpose |
|---|---|---|
| Sources | PostgreSQL, application events, APIs | Payment attempts and reference data |
| Ingestion | Debezium, Kafka | CDC, event transport and replay |
| Data contracts | Schema Registry, Great Expectations | Compatibility, validation and quality gates |
| Metric registry | Git, YAML, dbt Semantic Layer | Ownership and definition governance |
| Batch | Spark, Snowflake | Historical recomputation and backfills |
| Streaming | Flink | Low-latency updating aggregates |
| Serving | Snowflake, Redis, Metrics API | Historical and recent metric publication |
| ML | Versioned feature store | Point-in-time features |
| Operations | Airflow, Grafana | Orchestration and observability |

## Metrics as code

[`metrics/payment_success_rate.yaml`](metrics/payment_success_rate.yaml) is the single source of truth in the demo (JSON syntax, valid YAML 1.2). Two illustrative definition versions coexist:

- v2.1.0: SUCCESS / (SUCCESS + FAILED + PENDING).
- v3.0.0: SUCCESS / (SUCCESS + FAILED). This is a different business definition, not a correction to v2.1.0.

Both return NULL when the eligible population is empty. Store numerator and denominator; roll up by summing these components and dividing once, never average percentages. The demo uses UTC calendar-hour buckets and merchant, payment method and country. A rolling 30-day report combines the appropriate nonoverlapping buckets, with a clearly specified cutoff. The original example used a relative 30-day filter; the demo chooses fixed hourly buckets for reproducibility.

## Canonical payment attempts

One logical payment attempt has a stable attempt ID, creation time and dimensions. Observations carry a status and observed_at (when known to the system). The latest observation at or before the requested cutoff wins. Identical retries are ignored. Same-time conflicting observations and changing identity fields fail validation. The local simulation assumes UTC timestamps and reliable observation timestamps; production CDC should use a durable source revision/sequence plus ingestion knowledge time. A payment order can have multiple attempts; they must not be collapsed to a single order ID.

## Dual execution and consistency

Spark reads a complete canonical snapshot at a selected cutoff. Flink maintains an updating canonical table of attempts and emits changelog aggregates. Generated SQL expects `payment_attempts_canonical(window_start, merchant_id, payment_method, country, status)` with one current row per attempt; the streaming source additionally needs a stable primary key and update/retract semantics. The demo SQL uses a shared SQL subset, not a full dbt project or complete Flink deployment. Configure UTC, fixed bucket assignment, checkpointing, retention and compatible upsert sinks separately. For streaming freshness use updating aggregates, not a final-only window result. A late status change must retract the old contribution and add the new one. Do not sum the old and new status rows.

Streaming may be exact for observed input yet provisional for an incomplete period. Batch also is not certified until completeness and other quality checks pass. Reconciliation compares the same metric version, dimensions, time bucket, and cutoff. Missing buckets and different cutoffs are flagged separately from count drift. In production also match source snapshot IDs, filter and contract versions and publication revision; compare numerators and denominators, not just rounded ratios.

## Reproduce locally

Python 3.10+; no dependencies or cloud credentials.

```bash
python src/metrics.py
python -m unittest discover -s tests -v
```

The script renders four SQL files and writes `examples/output.json`. All input data are synthetic. The local prototype evaluates both paths with a shared Python evaluator at different cutoffs; it does not simulate a distributed Flink state backend or Kafka transport. SQLite tests verify the generated numerator and denominator expressions, not Spark/Flink dialect execution or numeric rounding.

### Example result

| Metric version | Early streaming | Later batch candidate | Streaming caught up |
|---|---:|---:|---:|
| 2.1.0 (all attempts) | 3/5 = 60.00% | 4/6 = 66.67% | 4/6 = 66.67% |
| 3.0.0 (terminal only) | 3/4 = 75.00% | 4/6 = 66.67% | 4/6 = 66.67% |

One duplicate retry is ignored, one pending attempt becomes successful and one failed attempt arrives late. Early versus later results are not directly comparable as a consistency test. The aligned-cutoff comparison matches. Completeness remains unknown because no independent source manifest is supplied.

## Contracts, serving and change management

See [operations](docs/operations.md) for contract violations, freshness, publication precedence, version migration, ownership and access control. See [technical review](docs/technical-review.md) for differences from the provided walkthrough. The repository contains original reference artwork (redistribute only with permission) and original demonstration code; no live cloud resources are provisioned.

## Repository layout

- `assets/`: original WebP and pixel-preserved RGBA PNG.
- `metrics/`, `contracts/`: definition and data contract.
- `src/`: local evaluator, canonicalizer, compiler, reconciliation.
- `sql/`: generated Spark/Flink SQL examples.
- `examples/`: synthetic events and actual local output.
- `tests/`: unit tests; `.github/workflows/ci.yml` runs them after upload.
- `docs/`: operations, technical review, test results and serving example.

## References

- User-supplied architecture and solution walkthrough, *Unified Batch + Real-Time Analytics Without Duplicated Logic* (reference material; no claim of company deployment).
- [dbt Semantic Layer architecture](https://docs.getdbt.com/docs/use-dbt-semantic-layer/sl-architecture)
- [dbt MetricFlow](https://docs.getdbt.com/docs/build/about-metricflow)
- [Flink window aggregation](https://nightlies.apache.org/flink/flink-docs-release-2.4/docs/sql/reference/queries/window-agg/)
- [Flink changelog conversion](https://nightlies.apache.org/flink/flink-docs-master/docs/sql/reference/queries/changelog/)

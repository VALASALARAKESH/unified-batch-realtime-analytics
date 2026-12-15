# Technical review

The supplied architecture and explanation are reference material. This repository makes explicit refinements rather than silently treating every claim as achieved.

- A shared definition prevents formula drift but does not guarantee equal outputs when windows, populations, versions, event cutoffs, data quality, rounding or access filters differ.
- dbt MetricFlow generates SQL for its supported query platforms; a custom compiler/adapter and streaming execution model are needed for Flink. Local compiler supports one ratio metric family only.
- Pending and terminal statuses are business population choices; two versions coexist. One current observation per attempt prevents duplicate or changed-status inflation.
- Streaming does not inherently mean approximate math; its result may be provisional due to late data. Batch likewise can be incomplete. An hourly or daily reconciliation alone cannot certify sub-minute outputs.
- Store sufficient statistics and roll up nonoverlapping buckets. Rates are not additive.
- Redis keys require version and grain, plus a controlled publication revision. Batch and streaming must not race to overwrite one shared value.
- Snowflake uses automatic micro-partitioning; evaluate clustering rather than assuming manually defined metric/date partitions.
- Completeness requires an independently known population or source progress, not simply row counts. Metric anomalies should trigger investigation rather than automatic retraining.
- No production infrastructure, automated downstream sign-off, full Schema Registry enforcement, API implementation, SLA monitoring or actual dbt integration is included. All scale figures are scenario targets.

# End-to-End Observability Data Management Architecture

## 1. Purpose

This architecture defines the data-management foundation for an enterprise observability solution spanning:

- Data observability
- Platform observability
- Service and application observability
- FinOps observability
- MLOps observability

The architecture assumes a federated operating model, decentralized data management, multiple data marts / data products, medallion architecture, multi-tenancy, and a shared enterprise observability foundation.

The immediate maturity scope is:

- **Level 1 – Monitoring:** collect, store, process, expose and alert on telemetry.
- **Level 2 – Correlation:** correlate telemetry across data, pipelines, services, platforms and costs.

The design deliberately separates **telemetry transport**, **durable observability storage**, and **domain-specific observability products**.

---

## 2. Architecture Principles

| Principle | Design Decision |
|---|---|
| Observability as data | Treat telemetry, lineage, usage, cost and operational metadata as governed enterprise data products. |
| Federated by design | Central platform provides standards, ingestion, canonical Silver models and shared controls; domains create their own Gold observability products. |
| Streaming-first, not streaming-only | Use event/streaming ingestion where sources support it, but retain batch and pull ingestion for control-plane, billing and configuration sources. |
| Durable Bronze | Streaming backbone is transport; Bronze is the replayable, source-faithful system of record. |
| Canonical Silver | Silver standardizes identities, timestamps, telemetry semantics, topology and cross-platform relationships. |
| Domain-owned Gold | Gold is intentionally extensible so domains can build fit-for-purpose observability products without duplicating collection logic. |
| Tenant-aware everywhere | Tenant identity is attached as early as possible and enforced throughout storage, processing, serving and access control. |
| Open standards first | Prefer OpenTelemetry for service telemetry and OpenLineage for data/pipeline lineage and run events. |
| Correlation over tool silos | The architecture must support cross-domain RCA, not separate dashboards per technology. |
| Retain by value | Retention depends on signal type, criticality, tier, compliance and analytical value. |
| Separate operational and analytical paths | Real-time alerting should not depend on long-running analytical processing. |
| Reprocessability | Raw events must remain replayable so parsing, enrichment and correlation logic can evolve. |
| Schema evolution | All telemetry contracts and canonical models must be versioned. |
| Least privilege | Central collection can be broad; domain consumers receive only authorized tenant/domain views. |

---

## 3. Target Logical Architecture

```text
                    +-----------------------------------------+
                    |        OBSERVABILITY PRODUCERS           |
                    |-----------------------------------------|
                    | Apps / APIs / Services                  |
                    | Airflow / dbt / Pipelines               |
                    | Databricks Workloads & System Tables    |
                    | AWS Data & Integration Services         |
                    | Data Quality / Data Products            |
                    | MLOps                                   |
                    | FinOps / Billing                        |
                    | Audit / Security / Network              |
                    +--------------------+--------------------+
                                         |
                         Push / Stream    |    Pull / Poll / Batch
                                         |
                                         v
                    +-----------------------------------------+
                    |      COLLECTION & ADAPTER LAYER          |
                    |-----------------------------------------|
                    | OpenTelemetry Collectors                |
                    | OpenLineage emitters / integrations     |
                    | CloudWatch / EventBridge adapters       |
                    | Databricks collectors / system tables   |
                    | AWS API / CUR collectors                |
                    | Custom REST/JDBC/SDK collectors         |
                    +--------------------+--------------------+
                                         |
                                         v
                    +-----------------------------------------+
                    |      STREAM / EVENT TRANSPORT            |
                    |-----------------------------------------|
                    | Amazon Kinesis and/or Amazon MSK        |
                    | SQS / SNS / EventBridge where suitable  |
                    | DLQ / replay / back-pressure controls   |
                    +-------------+---------------------------+
                                  |
                   +--------------+----------------+
                   |                               |
                   v                               v
        +----------------------+       +-----------------------------+
        | REAL-TIME HOT PATH   |       | BRONZE - RAW OBSERVABILITY |
        |----------------------|       |-----------------------------|
        | Alerts               |       | S3 + Delta / Databricks    |
        | L1/L2 operational    |       | Immutable raw telemetry    |
        | dashboards           |       | Replayable                 |
        | current state        |       | Tenant tagged              |
        +----------+-----------+       +-------------+---------------+
                   |                                 |
                   |                                 v
                   |                    +-----------------------------+
                   |                    | SILVER - CANONICAL MODEL    |
                   |                    |-----------------------------|
                   |                    | Normalize                   |
                   |                    | Deduplicate                 |
                   |                    | Enrich                      |
                   |                    | Entity resolve              |
                   |                    | Correlate                   |
                   |                    | Build topology              |
                   |                    | Current + historical state  |
                   |                    +-------------+---------------+
                   |                                  |
                   +------------------+---------------+
                                      |
                                      v
                    +-----------------------------------------+
                    |         GOLD - HIGH LEVEL                |
                    |-----------------------------------------|
                    | Data Observability                      |
                    | Pipeline Observability                  |
                    | Platform Observability                  |
                    | Service Observability                   |
                    | FinOps Observability                    |
                    | MLOps Observability                     |
                    | Domain / Tenant Observability Products  |
                    +-----------------------------------------+
```

---

# 4. Technology Mapping

| Architecture Capability | Preferred / Relevant Technology | Purpose |
|---|---|---|
| Service metrics, logs, traces | OpenTelemetry SDK + OpenTelemetry Collector | Standard telemetry generation, enrichment and export |
| Data lineage / data run telemetry | OpenLineage | Standard representation of Job, Run, Dataset and lineage events |
| Airflow telemetry | Airflow OpenLineage provider + Airflow metrics/logs | DAG/task lineage plus operational telemetry |
| AWS metrics/logs/events | CloudWatch, EventBridge, CloudTrail | AWS operational telemetry |
| AWS streaming backbone | Amazon Kinesis Data Streams | Managed real-time telemetry transport |
| Alternative event backbone | Amazon MSK | Kafka-compatible event streaming |
| Event routing | EventBridge | Event-driven integration and source routing |
| Buffering / decoupling | SQS | Durable queue and back-pressure isolation |
| Notifications | SNS | Notification fan-out where appropriate |
| Raw telemetry storage | Amazon S3 | Durable and economical observability lake storage |
| Lakehouse format | Delta Lake through Databricks | ACID, schema management, streaming + batch processing |
| Streaming processing | Databricks Structured Streaming | Bronze-to-Silver real-time/near-real-time transformation |
| Batch enrichment | Databricks Jobs / Lakeflow Jobs | Scheduled enrichment and historical processing |
| Workflow orchestration | Airflow and/or Databricks Jobs | Cross-system ingestion and processing |
| Databricks operational data | Databricks system tables | Usage, jobs, billing, query, audit and related platform telemetry |
| Catalog / data access | Unity Catalog | Govern Bronze, Silver, Gold datasets and tenant access |
| Long-term archive | S3 Intelligent-Tiering / Glacier classes | Warm/cold storage |
| FinOps | AWS CUR / Cost and Usage Data + Databricks billing system tables | Cost attribution and correlation |
| Query / exploration | Databricks SQL | Operational and historical analytics |
| Alert consumption | Existing enterprise ITSM / monitoring stack | L1/L2 incident workflows |
| Secrets | AWS Secrets Manager | Credentials for collectors and integrations |
| Identity | Enterprise IdP + AWS IAM + Unity Catalog | Human and machine authorization |

---

# 5. Ingestion Strategy

## 5.1 Hybrid Push + Pull Model

A single ingestion pattern should **not** be imposed across all sources.

| Ingestion Pattern | Best For | Examples | Expected Latency |
|---|---|---|---|
| Push / streaming | Runtime telemetry | OTLP logs, metrics, traces; custom app events | Seconds |
| Event-driven | Operational state changes | EventBridge events, CloudTrail events, lifecycle events | Seconds–minutes |
| OpenLineage event emission | Pipeline / dataset activity | Airflow DAG/task runs, Spark/dbt lineage | Seconds–minutes |
| Streaming read | Continuously updated operational tables/topics | Kinesis/MSK, supported streaming tables | Seconds–minutes |
| Poll / pull | Control-plane APIs | Databricks APIs, AWS APIs | Minutes–hours |
| Micro-batch | Slowly updated platform metadata | Job definitions, cluster metadata, workspace configuration | 5–60 min |
| Scheduled batch | Billing / FinOps | AWS CUR, Databricks billing | Hours |
| Snapshot | Configuration / reference state | tenant mapping, owners, criticality, environment metadata | Daily / on change |

### Recommended Rule

```text
Use PUSH when the producer knows that something happened.
Use PULL when the authoritative system owns a state that must be queried.
Use SNAPSHOT for slowly changing configuration.
Use DERIVED telemetry for calculated health, SLO, anomaly and cost metrics.
```

---

# 6. Telemetry Collection Layer

The collection layer decouples source technologies from the central observability data platform.

## Responsibilities

| Responsibility | Description |
|---|---|
| Protocol termination | OTLP, HTTP, REST, Kafka/Kinesis, file/API ingestion |
| Authentication | IAM roles, workload identity, service principals, tokens |
| Initial tenant attribution | Add tenant/domain/project when reliably known |
| Minimal enrichment | environment, region, workspace, source system |
| Filtering | Remove clearly unnecessary/high-risk payloads before central transport |
| PII/secret protection | Mask credentials, tokens and restricted payloads |
| Sampling | Trace or log sampling where volumes are excessive |
| Batching | Optimize event transfer |
| Retry | Controlled retries |
| Back pressure | Protect producers and downstream platform |
| Schema tagging | identify source schema/version |
| Health metrics | Collector health must itself be observable |

## OpenTelemetry Collector Pattern

```text
Receiver
   |
Processor
   |
Exporter
```

Recommended use:

- OTLP receiver for applications and services
- cloud / infrastructure receivers where suitable
- processors for resource attributes, tenant metadata, filtering and sampling
- exporters to the chosen event backbone and/or existing operational observability platform

Do **not** heavily transform telemetry in the collector. Complex domain normalization belongs in Silver.

---

# 7. Streaming / Event Backbone

The event backbone is **transport**, not the system of record.

## Recommended Logical Topics / Streams

```text
obs.metrics
obs.logs
obs.traces
obs.lineage
obs.pipeline-events
obs.platform-events
obs.data-quality
obs.mlops
obs.finops
obs.audit
obs.control
```

Physical partitioning can differ by scale and tenancy.

## Kinesis vs MSK

| Consideration | Kinesis | MSK |
|---|---|---|
| AWS-native integration | Strong | Strong |
| Operational overhead | Lower | Higher |
| Kafka ecosystem compatibility | Limited | Strong |
| Multi-consumer event platform | Good | Excellent |
| Kafka already strategic in enterprise | Less compelling | Strong fit |
| Simple managed AWS telemetry backbone | Strong fit | Possible |
| Portability across environments | Lower | Higher |

### Recommendation

Use **one enterprise-preferred backbone**, unless specific workloads justify both.

Do not create one stream per tenant by default. Prefer logical partitioning through tenant identifiers unless isolation, scale, compliance or noisy-neighbor requirements require dedicated streams.

---

# 8. Tenancy Model

Tenancy must exist at **identity, event, storage, compute, catalog and serving layers**.

## 8.1 Canonical Tenant Hierarchy

A recommended hierarchy is:

```text
enterprise
   |
business_domain
   |
data_domain
   |
tenant / project
   |
data_product
   |
environment
   |
resource / workload
```

Not every organization needs every level, but the IDs must be globally stable.

## 8.2 Mandatory Tenant Context

Every normalized telemetry record should carry, where applicable:

| Field | Meaning |
|---|---|
| `enterprise_id` | organization identifier |
| `business_domain_id` | business ownership |
| `data_domain_id` | data domain |
| `tenant_id` | logical platform tenant |
| `project_id` | engineering/project scope |
| `data_product_id` | data product ownership |
| `environment` | dev/test/stage/prod |
| `account_id` | AWS account |
| `region` | cloud region |
| `workspace_id` | Databricks workspace |
| `service_namespace` | logical service grouping |
| `resource_id` | native resource identity |
| `criticality_tier` | T1/T2/T3 |
| `owner_id` | accountable owner/team |

Unknown tenant attribution should be explicitly represented, not silently defaulted.

Example:

```text
tenant_resolution_status =
    RESOLVED
    PARTIAL
    UNKNOWN
    CONFLICT
```

## 8.3 Tenant Resolution

Tenant identity may be obtained from:

1. Source-provided attributes
2. Databricks cluster/job tags
3. AWS resource tags
4. Service namespace
5. Airflow DAG metadata
6. Unity Catalog catalog/schema mapping
7. Account/workspace mapping
8. Central tenant registry

The Silver layer should perform authoritative tenant resolution.

## 8.4 Tenant Isolation Options

| Model | Description | Use |
|---|---|---|
| Logical shared | Shared tables, mandatory `tenant_id` | Default for most telemetry |
| Catalog/schema isolation | Separate catalog/schema for regulated domains or major tenants | Stronger logical control |
| Storage-prefix isolation | Separate S3 prefixes/buckets | Useful for lifecycle/security boundaries |
| Physical account/workspace isolation | Dedicated AWS account / Databricks workspace | Highest isolation |
| Hybrid | Shared platform plus selected isolated tenants | Recommended enterprise model |

The tenancy model should be policy-driven rather than hard-coded into ingestion pipelines.

---

# 9. Bronze Layer

## 9.1 Purpose

Bronze is the immutable, minimally transformed, replayable source-of-record for observability telemetry.

Bronze answers:

> **What did the source emit?**

## 9.2 Storage

Recommended:

- Amazon S3
- Delta Lake where query/replay benefits justify it
- Registered in Unity Catalog
- Partitioned primarily by ingestion date/time and high-level signal class
- Avoid excessive physical partitioning by tenant when there are many tenants

Example:

```text
s3://enterprise-observability/bronze/

  otel/
    logs/
    metrics/
    traces/

  openlineage/
    run_events/
    dataset_events/
    job_events/

  databricks/
    audit/
    jobs/
    queries/
    compute/
    billing/
    lineage/

  aws/
    cloudwatch/
    cloudtrail/
    s3/
    lambda/
    glue/
    redshift/
    eks/
    network/
    integration/

  airflow/
    dag_runs/
    task_runs/
    scheduler/

  dq/
  mlops/
  finops/
```

## 9.3 Bronze Record Envelope

Use a common envelope even when the payload remains source-native.

| Field | Purpose |
|---|---|
| `event_id` | unique event identity |
| `event_time` | when the event occurred |
| `observed_time` | when producer/collector observed it |
| `ingestion_time` | when platform received it |
| `source_system` | Databricks/AWS/Airflow/etc. |
| `source_instance` | workspace/account/collector |
| `signal_type` | log/metric/trace/run/cost/etc. |
| `schema_name` | source schema |
| `schema_version` | version |
| `tenant_id_hint` | source-provided tenant |
| `environment` | runtime environment |
| `region` | source region |
| `collector_id` | collection component |
| `payload` | original event |
| `payload_hash` | duplicate/integrity support |
| `ingestion_batch_id` | replay lineage |
| `ingestion_status` | accepted/quarantined/etc. |

## 9.4 Bronze Design Rules

- append only
- preserve raw source semantics
- avoid business transformations
- tolerate schema evolution
- quarantine malformed records instead of dropping them
- record parsing/ingestion failures separately
- support replay by time range/source/tenant
- encrypt at rest
- enforce controlled access; raw logs can contain sensitive content
- retain ingestion lineage

---

# 10. Silver Layer

Silver is the **core of Level 2 observability**.

Silver answers:

> **What does the telemetry mean, which enterprise entity does it belong to, and how does it relate to other events?**

## 10.1 Silver Processing Functions

| Function | Description |
|---|---|
| Parse | convert source payloads to structured representation |
| Normalize | map source semantics into canonical fields |
| Deduplicate | resolve retries/re-emitted events |
| Time normalize | standard timestamp/timezone model |
| Tenant resolve | authoritative tenant/domain/project assignment |
| Entity resolve | convert native IDs into canonical enterprise entity IDs |
| Enrich | owner, criticality, tags, environment, product |
| Correlate | trace/run/job/dataset/resource/cost relationships |
| Quality validate | telemetry quality and completeness checks |
| Derive state | calculate current health/state |
| Aggregate | controlled rollups |
| Topology build | maintain entity relationships |
| SCD handling | retain changing configuration and ownership |
| Late event handling | process out-of-order and delayed events |

---

# 11. Canonical Silver Data Domains

Do **not** put everything into one universal telemetry table.

Recommended canonical domains:

| Silver Domain | Example Content |
|---|---|
| `metrics` | time-series platform/service/data metrics |
| `logs` | normalized searchable log metadata |
| `spans` | distributed traces |
| `pipeline_runs` | pipeline/DAG/job executions |
| `task_runs` | individual tasks/stages |
| `lineage_events` | dataset/job relationships |
| `datasets` | observed dataset entities |
| `data_quality_events` | assertions, quality measures |
| `platform_resources` | clusters, warehouses, compute, storage |
| `resource_usage` | CPU/memory/DBU/storage/query/etc. |
| `mlops_runs` | training/deployment/workflow operational telemetry |
| `finops_usage` | cloud/Databricks cost and usage |
| `audit_events` | operational/security/audit events |
| `incidents` | observed incident lifecycle |
| `entities` | canonical entity registry |
| `entity_relationships` | topology graph |
| `entity_state` | current/historical operational state |
| `tenant_registry` | authoritative tenant mapping |
| `telemetry_quality` | completeness/latency/drop/collector health |

---

# 12. Canonical Entity and Correlation Foundation

Detailed canonical-model design can be done separately, but the data platform must reserve these concepts now.

## Core Entity Types

```text
DOMAIN
TENANT
DATA_PRODUCT
DATASET
PIPELINE
JOB
TASK
RUN
SERVICE
SERVICE_INSTANCE
APPLICATION
MODEL
MODEL_ENDPOINT
WORKSPACE
COMPUTE
WAREHOUSE
AWS_RESOURCE
STORAGE
API
COST_OBJECT
INCIDENT
SLO
```

## Relationship Examples

```text
DATA_PRODUCT CONTAINS DATASET
PIPELINE PRODUCES DATASET
PIPELINE CONSUMES DATASET
AIRFLOW_DAG ORCHESTRATES JOB
JOB RUNS_ON COMPUTE
SERVICE CALLS SERVICE
SERVICE READS DATASET
MODEL USES DATASET
MODEL SERVED_BY ENDPOINT
ENDPOINT RUNS_ON PLATFORM
RESOURCE INCURS COST
RUN INCURS COST
INCIDENT IMPACTS DATA_PRODUCT
```

## Correlation Keys

| Correlation Category | Example Keys |
|---|---|
| Trace correlation | trace_id, span_id |
| Pipeline | dag_id, job_id, task_id, run_id |
| Databricks | workspace_id, cluster_id, warehouse_id, job_id |
| AWS | account_id, region, ARN, resource ID |
| Data | catalog, schema, table, dataset URI |
| OpenLineage | namespace, job name, run ID, dataset namespace/name |
| MLOps | experiment ID, run ID, registered model, endpoint |
| Cost | resource ID, usage account, SKU, tags |
| Tenant | tenant_id, project_id, data_product_id |

A canonical `entity_id` should link multiple native identifiers to one enterprise concept.

---

# 13. Streaming Bronze-to-Silver Processing

Recommended physical pattern:

```text
Producer
  |
Collector
  |
Kinesis / MSK
  |
  +---------------------------> Real-Time Operational Path
  |
  v
Bronze / S3 / Delta
  |
Databricks Structured Streaming
  |
  +-- parse
  +-- validate
  +-- deduplicate
  +-- enrich
  +-- tenant resolve
  +-- entity resolve
  +-- correlate
  +-- watermark / late-event handling
  |
  v
Silver Delta Tables
```

## Streaming Requirements

| Capability | Requirement |
|---|---|
| Exactly-once outcome | Idempotent writes and event IDs |
| Replay | Re-read Bronze by checkpoint/range |
| Late events | Watermark policy per signal |
| Schema evolution | controlled version compatibility |
| Dead letter | malformed / non-conforming records |
| Backfill | batch and streaming use same canonical transformations where possible |
| Checkpointing | resilient stream state |
| Autoscaling | based on lag and throughput |
| Tenant fairness | prevent one tenant from starving others |
| Observability | lag, throughput, failure, duplicate and discard metrics |

---

# 14. Real-Time Hot Path

Do not require all operational alerting to wait for lakehouse transformation.

Two paths can coexist:

```text
                Event Backbone
                 /          \
                /            \
      Operational path      Durable path
            |                   |
        Alerting             Bronze
        current state           |
        L1/L2 views           Silver
                                |
                              Gold
```

The hot path is for:

- immediate service failure
- pipeline/job failure
- severe SLA threshold
- platform outage
- critical trace/error events
- stream backlog
- collection failure

Silver/Gold is for:

- historical correlation
- RCA analysis
- cross-domain health
- cost correlation
- capacity trends
- reliability metrics
- SLA/SLO analysis

---

# 15. Hot / Warm / Cold Storage Design

Storage tier and logical retention are separate concepts.

## Recommended Baseline

| Telemetry Type | Hot | Warm | Cold / Aggregate |
|---|---:|---:|---:|
| Raw traces | 7–14 days | 30–90 days | aggregate / sample to 12–13 months |
| Raw logs | 14–30 days | 90 days | selected logs 12–13 months |
| High-resolution metrics | 30 days | 90 days | rollups 13–36 months |
| Aggregated metrics | 90 days | 13 months | 2–3 years |
| Pipeline/task runs | 90 days | 1 year | 2–3 years |
| Lineage | 90 days | 1 year | 2–3+ years |
| Data-quality events | 90 days | 1 year | 2–3 years |
| Platform utilization | 90 days | 13 months | 2–3 years |
| MLOps operational metadata | 90 days | 1 year | 2–3 years |
| FinOps usage | 90 days | 13 months | 3–7 years per finance policy |
| Audit/security | policy-driven | policy-driven | compliance-driven |

These are starting defaults, not universal mandates.

## S3 Tier Mapping

| Logical Tier | Suggested AWS Storage |
|---|---|
| Hot | S3 Standard / Intelligent-Tiering Frequent |
| Warm | S3 Intelligent-Tiering Infrequent Access / Standard-IA where predictable |
| Cool | Intelligent-Tiering Archive Instant Access |
| Cold/archive | Glacier Flexible Retrieval / Deep Archive where recovery latency is acceptable |

---

# 16. Roll-Up Strategy

High-resolution telemetry should not be retained forever.

Example:

| Age | Metric Resolution |
|---|---|
| 0–30 days | 1 minute |
| 31–90 days | 5 minutes |
| 3–13 months | 1 hour |
| >13 months | daily aggregates |

Rollups must preserve:

- min
- max
- average
- p50/p95/p99 where applicable
- count
- failure count
- sum where additive
- availability / error rate
- cost totals

Never average percentiles to create higher-level percentiles.

---

# 17. Retention Policy Dimensions

Retention should be calculated from:

```text
retention_policy =
    signal_type
  + data_product_tier
  + environment
  + tenant_classification
  + regulatory_requirement
  + RCA_value
  + cost
  + security_classification
```

Example:

```text
T1 production pipeline telemetry
    > longer detailed retention

T3 development telemetry
    > shorter retention

FinOps
    > finance retention

Security audit
    > compliance retention
```

---

# 18. Databricks-Specific Data Sources

Databricks system tables should be treated as important observability sources, not as the long-term observability repository.

Relevant domains include:

- billing and usage
- audit
- query history
- jobs / Lakeflow
- lineage
- compute-related operational data where available
- serving / AI-related telemetry where relevant

Important architectural implication:

> Source-system retention and delivery latency must not determine enterprise observability retention or SLA.

The platform should ingest required source telemetry into its own governed storage when longer retention or cross-source correlation is required.

---

# 19. AWS Observability Sources

## Data Services

- S3
- Glue
- Redshift
- RDS/Aurora where applicable
- DynamoDB
- Kinesis
- MSK
- OpenSearch
- EMR if used

## Integration / Compute

- Lambda
- Step Functions
- EventBridge
- SQS
- SNS
- API Gateway
- ECS/EKS
- EC2
- VPC / PrivateLink / network telemetry

## Management / FinOps

- CloudWatch
- CloudTrail
- AWS Config where relevant
- CUR / Cost and Usage Data
- tagging metadata
- account / organizational metadata

Do not attempt to centralize every CloudWatch metric indiscriminately. Curate based on observability use cases and tier.

---

# 20. Airflow Observability

Collect:

| Area | Telemetry |
|---|---|
| DAG | DAG state, duration, schedule delay |
| Task | task state, retries, duration |
| Scheduler | heartbeat, scheduler delay |
| Executor | queue / worker utilization |
| Logs | task/runtime failures |
| Lineage | input/output datasets through OpenLineage |
| SLA | DAG/task SLA misses |
| Correlation | DAG run → Databricks job → dataset |

OpenLineage should be used to establish standardized run/job/dataset relationships where supported.

---

# 21. MLOps Observability Scope

This architecture currently covers **MLOps operational observability**, not full model-quality observability.

Collect:

- training pipeline status
- experiment run metadata
- feature pipeline execution
- model registration events
- deployment events
- serving endpoint operational health
- inference infrastructure latency/error/resource metrics
- compute utilization
- deployment version
- ML pipeline cost

Model drift, business efficacy and prediction-quality observability can be added as a separate advanced domain.

---

# 22. FinOps Data Architecture

FinOps must be joinable with operational telemetry.

## Required Cost Grain

Where technically possible:

```text
enterprise
  -> business domain
  -> tenant/project
  -> data product
  -> workspace/account
  -> service/resource
  -> cluster/warehouse
  -> pipeline/job/run
  -> model endpoint
```

Not all cost can be precisely allocated at every level. Store:

```text
allocation_method =
    DIRECT
    TAG_BASED
    USAGE_BASED
    PROPORTIONAL
    ESTIMATED
    UNALLOCATED
```

Also persist `allocation_confidence`.

---

# 23. Data Quality for Observability Data

The observability platform itself needs observability-data quality.

Measure:

| Quality Dimension | Example |
|---|---|
| Completeness | expected sources reporting |
| Freshness | ingestion lag |
| Accuracy | valid entity mapping |
| Duplication | duplicate event rate |
| Schema conformity | contract violations |
| Tenant resolution | % resolved tenant |
| Entity resolution | % resolved resource/entity |
| Delivery health | dropped / retried records |
| Continuity | missing time windows |
| Correlation coverage | % events linked across layers |

This should become a platform SLO.

---

# 24. Governance and Security

## Controls

- encryption in transit and at rest
- private networking where required
- AWS IAM least privilege
- Unity Catalog grants
- tenant-aware row filtering / views
- sensitive log-field masking
- secret detection
- retention policies
- legal hold where needed
- auditability of observability access
- service identities for collectors
- environment segregation
- schema and contract ownership
- producer onboarding governance

## Access Model

| Persona | Typical Access |
|---|---|
| Central observability platform | cross-tenant platform access |
| L1 support | operational Gold + current state |
| L2 support | Gold + correlated Silver views |
| Data engineer | own tenant/project |
| Platform engineer | platform-domain Silver/Gold |
| FinOps | cost + utilization across authorized scope |
| Domain owner | domain/data-product Gold |
| Executive | aggregated health/SLA/cost only |
| Security | authorized audit/security telemetry |

Raw Bronze access should be restricted.

---

# 25. Catalog and Namespace Design

Illustrative Unity Catalog layout:

```text
obs_bronze
  otel
  openlineage
  databricks
  aws
  airflow
  finops
  mlops

obs_silver
  telemetry
  topology
  pipelines
  data
  platform
  services
  mlops
  finops
  tenancy
  control

obs_gold_shared
  operational
  support
  reliability
  finops
  platform

obs_gold_<domain>
  data_products
  domain_health
  domain_cost
```

For highly regulated tenants, dedicated catalogs/storage may replace shared logical tenancy.

---

# 26. Gold Layer - High-Level Only

Gold should be treated as a **semantic and product layer**, not merely aggregate tables.

| Gold Product | Main Consumers | Example Outputs |
|---|---|---|
| Data Observability | data engineering, data owners | freshness, volume, schema, quality, SLA |
| Pipeline Observability | L1/L2, engineering | run health, dependency, failure, duration |
| Platform Observability | platform/SRE | compute, storage, network, capacity |
| Service Observability | application/SRE | latency, error, traces, dependency health |
| FinOps Observability | FinOps, leaders, platform | cost, utilization, anomaly, attribution |
| MLOps Observability | ML engineering / platform | training/deployment/serving operations |
| Data Product Observability | domain/product owner | product health, dependencies, SLA, cost |
| Support Observability | L1/L2 | incident context and likely affected dependencies |

Domains should be able to create:

```text
gold_sales_observability
gold_risk_observability
gold_manufacturing_observability
...
```

using centrally governed Silver contracts.

---

# 27. Level 1 and Level 2 Mapping

| Capability | Level 1 - Monitoring | Level 2 - Correlation |
|---|---|---|
| Collection | Yes | Yes |
| Logs/metrics/traces | Yes | Yes |
| Pipeline health | Yes | Yes |
| Dataset quality | Yes | Yes |
| Cost visibility | Yes | Yes |
| Alerts | Yes | Yes |
| Canonical entity IDs | Basic | Mandatory |
| Tenant mapping | Mandatory | Mandatory |
| Topology graph | Limited | Mandatory |
| Cross-system IDs | Partial | Strong |
| End-to-end dependency | No/limited | Yes |
| Business impact | Limited | Yes |
| Cross-domain RCA context | Limited | Yes |
| Cost + failure correlation | No/limited | Yes |

---

# 28. Recommended Deployment Pattern

```text
Central Observability Platform

Shared:
  - collection standards
  - event backbone
  - Bronze
  - canonical Silver
  - tenant registry
  - entity resolution
  - topology
  - retention services
  - platform controls

Federated:
  - domain Gold
  - local thresholds
  - data-product health
  - domain dashboards
  - domain-specific SLOs
  - domain-specific alerts

Isolated where required:
  - regulatory tenants
  - restricted security logs
  - high-volume/noisy tenants
```

---

# 29. Key Non-Functional Requirements

| Area | Requirement |
|---|---|
| Availability | collection failure must not block source workloads |
| Scalability | independently scale collection, transport, processing, storage and serving |
| Durability | Bronze is durable and replayable |
| Latency | differentiated by signal class |
| Security | least privilege and tenant isolation |
| Cost | sampling, rollups, retention and storage tiering |
| Reliability | DLQ, retry, checkpoint, replay |
| Interoperability | open standards and source adapters |
| Extensibility | new telemetry types without replatforming |
| Governance | versioned contracts and ownership |
| Operability | observability platform monitors itself |
| Portability | avoid unnecessary proprietary coupling at collection boundary |

---

# 30. Reference Latency Classes

| Class | Target | Example |
|---|---|---|
| T0 | seconds | service errors, critical incidents |
| T1 | < 5 min | pipeline state, platform operational telemetry |
| T2 | < 1 hour | control-plane and job history |
| T3 | < 24 hours | billing, allocation, deep analytics |

Every source should declare:

```text
source_id
latency_class
expected_frequency
expected_volume
retention_class
criticality
tenant_scope
owner
schema_version
```

---

# 31. Recommended Next Design Artifacts

The data-management architecture is sufficiently defined to proceed next with:

1. **Canonical Observability Data Model**
   - Entity
   - Event
   - Metric
   - Span
   - Run
   - Dataset
   - Relationship
   - State
   - Cost
   - Incident
   - SLO

2. **Entity Resolution & Correlation Design**
   - Databricks ↔ AWS ↔ Airflow ↔ OpenTelemetry ↔ OpenLineage

3. **Source-to-Target Telemetry Matrix**
   - exact AWS/Databricks/Airflow sources
   - push/pull mechanism
   - expected latency
   - target Bronze/Silver object
   - retention

4. **Tenant Security Model**
   - row/filter/catalog isolation patterns
   - shared vs dedicated infrastructure decision criteria

5. **Gold Product Contracts**
   - Data Observability
   - FinOps
   - Platform
   - Services
   - MLOps
   - Support/L1/L2

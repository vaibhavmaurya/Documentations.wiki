# End-to-End Pipeline Lineage Monitoring — UX Specification

**Document Version:** 2.1
**Status:** Draft for Review
**Platform:** IDAF Data Observability — Powered by Acceldata ADOC
**Stack:** Apache Airflow · dbt Cloud · Databricks Workflows · AWS · Delta Lake

---

## Table of Contents

1. [Design Philosophy](#1-design-philosophy)
2. [Scope](#2-scope)
3. [Supported Platforms and Entities](#3-supported-platforms-and-entities)
4. [Lineage Conceptual Model](#4-lineage-conceptual-model)
5. [User Personas — Summary](#5-user-personas--summary)
6. [Jobs-to-Be-Done](#6-jobs-to-be-done)
7. [User Journey Maps](#7-user-journey-maps)
8. [Navigation and Entry Points](#8-navigation-and-entry-points)
9. [Interaction: Pipeline Health Overview](#9-interaction-pipeline-health-overview)
10. [Interaction: Lineage Explorer](#10-interaction-lineage-explorer)
11. [Lineage Perspectives](#11-lineage-perspectives)
12. [Interaction: Run-Level Lineage and Execution Timeline](#12-interaction-run-level-lineage-and-execution-timeline)
13. [Interaction: Impact Analysis](#13-interaction-impact-analysis)
14. [Interaction: Root-Cause Investigation](#14-interaction-root-cause-investigation)
15. [Interaction: Column-Level Lineage](#15-interaction-column-level-lineage)
16. [Node Specification](#16-node-specification)
17. [Edge Specification](#17-edge-specification)
18. [Data Quality Integration](#18-data-quality-integration)
19. [Node and Edge Interaction Behaviours](#19-node-and-edge-interaction-behaviours)
20. [Large Graph Handling](#20-large-graph-handling)
21. [Search and Navigation](#21-search-and-navigation)
22. [Empty and Error States](#22-empty-and-error-states)
23. [Organizational Metadata and Filtering](#23-organizational-metadata-and-filtering)
24. [Tenancy and Access Control](#24-tenancy-and-access-control)
25. [Logs, Events, and Metrics Panel](#25-logs-events-and-metrics-panel)
26. [Non-Functional Requirements](#26-non-functional-requirements)
27. [Acceptance Criteria](#27-acceptance-criteria)

---

## 1. Design Philosophy

| Principle | Statement |
|---|---|
| **Goal First** | Every interaction exists to serve a persona goal. Anything that does not advance a goal is noise. |
| **Monitoring Before Exploration** | Lineage must first signal health or failure, then let the user explore why. |
| **Shortest Path to Insight** | An engineer investigating a failure must reach root cause within the fewest interactions possible. |
| **Context Without Context Switching** | Status, ownership, quality, and SLA must be visible on the lineage canvas — no separate tool required. |
| **Progressive Disclosure** | Surface summary information first; reveal technical detail on demand. |
| **Alert-Driven Entry** | Lineage must be reachable directly from an alert, with the failing run pre-loaded. |
| **Role-Sensitive Defaults** | Default view, lineage depth, and detail level must match the logged-in persona. |
| **Accessibility** | Status, severity, and relationship type must never be communicated by colour alone. |

---

## 2. Scope

| In Scope | Out of Scope |
|---|---|
| E2E pipeline-to-pipeline and pipeline-to-data lineage | Pipeline scheduling and configuration |
| Dataset-to-dataset lineage | Data quality rule authoring |
| Run-level and execution timeline lineage | Infrastructure administration |
| Impact analysis — downstream of a failure or change | Complete log management |
| Root-cause investigation — upstream from a failure | Business rule management |
| Column-level field-to-field lineage | Data classification authoring |
| Data quality overlay on lineage nodes | Environment comparison (sandbox vs production) |
| SLA and criticality tracking | |
| Cross-platform run correlation (Airflow ↔ dbt ↔ Databricks) | |
| Alert-driven entry points | |
| Persona-based default views | |
| Tenant-isolated, RBAC-enforced lineage | |
| Export and shareable deep links | |

---

## 3. Supported Platforms and Entities

| Platform | Supported Entities | Integration Method |
|---|---|---|
| Apache Airflow | DAG, DAG run, Task, Task Instance | OpenLineage, ADOC SDK |
| dbt Cloud | Project, Job, Run, Model, Test, Source | dbt Cloud API connector |
| Databricks | Workspace, Workflow, Job, Run, Task, Notebook | OpenLineage, Databricks API |
| Delta Lake / AWS S3 | Catalog, Schema, Table, View, File, Partition | Unity Catalog, Scanner |
| External Sources | JDBC, S3, API endpoint, SaaS system | Manual registration, Scanner |

> Airflow is always the orchestration root. When Airflow triggers a dbt job or Databricks Workflow, the Airflow DAG run is the root of the cross-platform run correlation tree.

---

## 4. Lineage Conceptual Model

### 4.1 Full Technical Lineage (Cross-Platform)

The complete model connects all platforms into a single directed graph:

```
External Source / S3 / JDBC
        │
        ▼
  Airflow DAG  ──── contains ────► Airflow Tasks
        │
        ├── triggers ──────────────► dbt Cloud Job
        │                                  │ executes
        │                            dbt Models (chain)
        │                                  │
        └── triggers ──────────────► Databricks Workflow
                                           │ contains
                                     Databricks Tasks
                                           │
                        ┌──────────────────┘
                        ▼
               Output Dataset (Delta Table)
                        │
                        ▼
          Downstream Consumer Pipelines / BI / ML
```

### 4.2 Persona-Specific Lineage Views

The same underlying graph is presented differently based on persona. These are not separate graphs — they are filtered views of the same model.

---

#### ETL Engineer View — Input → Process → Output

The ETL Engineer needs to see the **full execution chain**: what data entered a pipeline, exactly which jobs and tasks processed it (in sequence), and what datasets were produced. Every processing step is visible and inspectable.

```
[Input Dataset A]  ──read──►  [Airflow DAG]
[Input Dataset B]  ──read──►      │
                               [Task: Ingest]
                                   │ triggers
                               [dbt Job]
                                   │ executes
                               [Model: stg_orders]
                               [Model: int_orders]
                               [Model: fct_orders]
                                   │ triggers
                               [Databricks Workflow]
                               [Task: Validate]
                               [Task: Publish]
                                   │ writes
                           [Output Dataset: gold.fct_orders]
```

**Key behaviours for this view:**
- All pipeline nodes are expanded to show individual tasks, models, and notebooks by default
- Edges carry run-level status (succeeded, failed, skipped) when an execution is selected
- Input and output datasets are always visible; intermediate datasets between models are shown on demand
- Column-level lineage is accessible from any dataset node

---

#### Data Steward View — Dataset to Dataset

The Data Steward needs to understand **which datasets are used to build other datasets**. The orchestration machinery (DAGs, tasks, workflows) is abstracted away. The graph shows datasets as primary nodes and the transformation relationship between them.

```
[Source Dataset A]  ──transforms into──►  [Intermediate Dataset]
[Source Dataset B]  ──transforms into──►       │
                                         ──transforms into──►  [Target Dataset: gold.fct_orders]
                                                                        │
                                                       ──consumed by──►  [Downstream Dataset: rpt_revenue]
                                                       ──consumed by──►  [Downstream Dataset: ml_features]
```

**Key behaviours for this view:**
- Pipeline and task nodes are collapsed into a single transformation edge with a label showing the pipeline name
- Clicking a transformation edge reveals the pipeline name, owner, and last run status — without expanding into tasks
- Dataset nodes carry freshness, quality score, owner, domain, and SLA indicators
- Column-level lineage is the primary drill-down action for stewards

---

#### Data Owner / Business View — Logical Pipeline to Data Product

The Data Owner sees logical pipeline names and data product names only. No task-level detail is visible unless the owner explicitly expands a node.

```
[Source System A]
       │
  [Logical Pipeline: customer_orders_etl]
  Health: 94%  ·  SLA: ⚠ At Risk  ·  Owner: Data Engineering
       │
  [Data Product: Customer Orders Gold]
       │
  [Consuming Application: Revenue Dashboard]
```

---

#### Data Operations View — Run-Scoped with Status Overlay

The Ops engineer always works in the context of a **specific run**. The graph is the same as the ETL Engineer view but every node and edge is coloured by that run's execution status, and the execution timeline is the primary navigation mechanism.

---

## 5. User Personas — Summary

| Persona | Role | Primary Goal | Key Question | Default Perspective | Entry Point |
|---|---|---|---|---|---|
| **Data Operations Engineer** | On-call and operational pipeline support | Detect and resolve failures before downstream consumers are impacted | *"What broke, what is affected, and who do I tell?"* | Execution + Root-Cause | Alert deep link → failed run |
| **ETL Pipeline Engineer** | Builds and maintains DAGs, dbt models, Databricks Workflows | Understand the full dependency chain before making a change | *"If I change this model, what else breaks?"* | Pipeline view — full execution detail | Search → pipeline or model name |
| **Data Steward** | Owns data quality and governance for a domain | Know whether a critical dataset is trustworthy and trace its origins | *"Who writes to this table, when was it last updated, is the data reliable?"* | Dataset-centric — dataset-to-dataset | Data catalog → View Lineage |
| **Data Owner / Product Owner** | Business sponsor of a data product | Know whether data products are delivered on time and are reliable | *"Is my data product healthy and what is the upstream risk?"* | Business / collapsed logical view | Data product page → Lineage tab |
| **Platform Administrator** | Operates the IDAF Lakehouse platform | Maintain complete, accurate lineage coverage across all platforms | *"How complete is our lineage and where are the gaps?"* | Cross-platform admin view | Admin home → Coverage view |
| **Support / Incident Responder** | Escalated incident response | Identify the owning team and downstream impact of a failure quickly | *"Who do I escalate to and what is broken?"* | Incident summary view | Alert link → Impact summary |

### Persona Pain Points and Success Conditions

| Persona | Current Pain Point | Success Condition |
|---|---|---|
| Data Operations | Jumps between Airflow, dbt Cloud, Databricks, and CloudWatch to piece together one failure | Root cause identified within 5 minutes of alert, without leaving the platform |
| ETL Engineer | dbt lineage is disconnected from Airflow and Databricks; no data asset health alongside pipeline graph | All downstream dependents with quality and SLA signals on one canvas before deployment |
| Data Steward | Lineage shows technical pipeline names with no business context; quality results are separate | Any domain dataset shows producer/consumer lineage, quality score, freshness, and ownership in one view |
| Data Owner | Cannot read technical lineage graphs; no business-language health summary | Collapsed logical lineage with a health score and SLA status, readable without engineering knowledge |
| Platform Admin | No single view of lineage coverage; unresolved nodes are hard to find | Cross-platform coverage dashboard with gap indicators and integration health |
| Support | Cannot navigate technical lineage without engineering knowledge | Owner team and downstream impact visible within 60 seconds of opening the alert link |

---

## 6. Jobs-to-Be-Done

| Persona | Job | Trigger | Success Condition | UI Failure Mode to Prevent |
|---|---|---|---|---|
| Data Operations | Identify root cause of a failure | Alert received | Root cause node and error identified without switching tools | Requiring 3 separate tools to correlate one cross-platform failure |
| Data Operations | Assess blast radius | Failed run identified | All impacted downstream datasets listed with criticality tier | Showing only immediate neighbours |
| ETL Engineer | Pre-change impact analysis | Before deploying a change | All downstream dependents visible with quality and SLA | Showing lineage without data asset health |
| ETL Engineer | Validate a completed run | Build deployed or scheduled run completed | All tasks, models, and output datasets shown with status | Showing only pipeline-level status without asset-level detail |
| Data Steward | Audit dataset producers and consumers | Governance review | Full producer/consumer chain with ownership and freshness | Showing pipelines without business ownership context |
| Data Steward | Trace a PII field | Compliance audit | Column-level lineage from source to reporting table | Table-level lineage only |
| Data Owner | Review data product health | Morning check or business review | SLA status, freshness, and health score in one view | A technical graph requiring engineering knowledge |
| Platform Admin | Identify lineage coverage gaps | Weekly platform review | Unresolved nodes, coverage gaps, integration health | Hiding incomplete or unresolved nodes |
| Support | Identify owner and escalation path | Business escalation | Owner team visible within 60 seconds | No ownership information on lineage nodes |

---

## 7. User Journey Maps

### 7.1 Data Operations — Alert to Root Cause

```
Alert fires (Slack / PagerDuty)
"customer_orders_etl | FAILED | P1 | [View Lineage →]"
         │
         ▼
Run-level lineage opens — pre-loaded context
  · Failing node pre-selected: dbt model stg_orders
  · Error summary visible in panel: "Null rate on order_id: 23% > 5% threshold"
  · Execution timeline rendered; failing span is highlighted
         │
         ▼
Engineer reviews error in details panel (no tool switch)
  · Records read: 1.2M  ·  Records written: 0  ·  Duration: 3m 41s
  · Quality policy result linked
         │
         ▼
Engineer clicks "Trace Upstream"
  · Graph expands upstream; Root-Cause perspective activates
  · Upstream source: s3://raw/orders — Freshness warning "4h 12m late, expected every 2h"
         │
         ▼
Engineer clicks "View Impact"
  · Downstream: 3 pipelines, 2 Tier-1 datasets at risk
  · SLA: rpt_revenue deadline in 2h 14m
         │
         ▼
Engineer copies shareable deep link → pastes in incident channel
  · Recipient sees access-controlled version of the same view
         │
         ▼
On re-run: lineage updates near real-time; all nodes green; SLA resolves
```

---

### 7.2 ETL Engineer — Pre-Change Impact Analysis

```
Engineer searches "fct_orders" in global search
  · Autocomplete: dbt model | catalog.gold.fct_orders | Owner: Data Engineering
         │
         ▼
Lineage Explorer opens — Pipeline perspective, fct_orders centred
  · Full Input → Process → Output chain visible
  · Upstream: stg_orders → int_orders → fct_orders
  · Downstream: 4 datasets, 2 pipelines, 1 BI connection
         │
         ▼
Engineer sets depth to "All Downstream"
  · Tier-1 dataset: rpt_customer_revenue highlighted
  · SLA indicator: expected by 06:00 daily — at risk
         │
         ▼
Engineer opens Column Lineage on fct_orders
  · order_total: raw.orders.amount → SUM in int_orders → fct_orders.order_total
  · Downstream: rpt_customer_revenue.revenue ← fct_orders.order_total
         │
         ▼
Engineer either proceeds with change or flags dependency to dataset owner before deploying
```

---

### 7.3 Data Steward — Dataset Audit

```
Steward opens catalog.gold.fct_orders in data catalog
  · Clicks "View Lineage"
         │
         ▼
Dataset perspective activates — fct_orders centred
  · Producers (left): 3 pipeline nodes shown as single edges with pipeline label
  · Consumers (right): rpt_revenue, ml_features, marketing_dashboard
         │
         ▼
Steward reviews node details panel
  · Owner: Data Engineering  ·  Steward: Jane D.
  · Freshness: updated 45m ago, expected every 2h — On Time
  · Quality: 98.4% — last 7 days
         │
         ▼
Steward opens Policies tab
  · 3 active: completeness, referential integrity, freshness — all passing
  · 1 warning: row count variance
         │
         ▼
Steward exports lineage as PDF for governance review
  · Export contains only entities within the steward's domain access
```

---

## 8. Navigation and Entry Points

### 8.1 Primary Entry Points

| Entry Point | Where | Context Pre-Loaded |
|---|---|---|
| Alert deep link | Slack / PagerDuty / ADOC alert | Run ID, failed node, error summary |
| Pipeline listing | ADOC → Discover → Pipelines → pipeline name | Pipeline context, latest run |
| Dataset asset page | ADOC → Discover → Assets → View Lineage | Dataset as lineage root, dataset perspective |
| Global search | Global header search bar | Selected entity as lineage root |
| Run details page | ADOC → Pipeline Run Details → View Lineage | Specific run, execution timeline |
| Data product page | ADOC → Data Products → Lineage tab | Data product, business perspective |
| Node context menu | Any node on the canvas | Impact or root-cause perspective pre-set |

### 8.2 Navigation Hierarchy

```
Pipeline Health Overview          ← Default landing page for Ops and Admin
       │
       └──► Lineage Explorer      ← Interactive canvas; persona perspective active
                   │
                   ├──► Run-Level Lineage + Execution Timeline
                   ├──► Impact Analysis View
                   ├──► Root-Cause Investigation View
                   └──► Column-Level Lineage View
```

---

## 9. Interaction: Pipeline Health Overview

This is the landing page for lineage and pipeline monitoring. It answers: **"What is the state of all pipelines right now?"** — before any lineage exploration begins.

### 9.1 Summary Cards

Four always-visible summary cards at the top of the page. Each card is interactive.

| Card | Shows | Click Action |
|---|---|---|
| Total Pipelines | Count of registered pipelines in scope | Resets table to show all |
| Runs (Last 24h) | Total runs, with success/failure breakdown | Click a segment → filters table to that status |
| SLA Breaches | Count of pipelines that missed SLA, grouped by priority | Click → filters table to SLA-breached pipelines |
| Open Alerts | Alert count by severity (Critical, High, Medium, Low) | Click a severity → filters table to that alert severity |

### 9.2 Pipeline Health Table

| Column | Description |
|---|---|
| Pipeline Name | Name with platform icon and domain badge. Click → opens run-level lineage. |
| Status | Last run outcome: Succeeded / Failed / Running / Cancelled / Unknown |
| Reliability | 7-day success rate (%) with a mini sparkline |
| SLA | On Time / At Risk / Breached / Not Set |
| Open Alerts | Count by severity icon |
| Last Run | Timestamp and duration deviation from baseline (e.g. +3m vs avg) |
| Downstream Impact | Count of downstream pipelines and datasets at risk if this pipeline fails |
| Actions | Open Lineage · View Latest Run · View Alerts |

**Grouping:** Pipelines are grouped by Criticality Tier (Tier 1 first) by default. Each group is collapsible.

**Filtering:** All filter dimensions from Section 23 apply. Filter state is preserved in the URL.

**Persona defaults:**

| Persona | Default Sort | Default Filter |
|---|---|---|
| Data Operations | Status DESC (Failed first) | All, last 24h |
| ETL Engineer | Reliability ASC (lowest first) | My team's pipelines, last 7 days |
| Data Steward | Domain grouping | Their domain, last 7 days |
| Data Owner | Tier 1 first | Their data products, last 24h |
| Platform Admin | SLA Breaches first | All tenants, last 24h |

### 9.3 Recent Failures Timeline

A horizontal timeline below the table showing the last 6 hours of failures across the namespace. Each failure marker is clickable and opens the run-level lineage for that specific run, with the failing node pre-selected.

---

## 10. Interaction: Lineage Explorer

The Lineage Explorer is the central interactive canvas for lineage visualization. It is reached from search, the Pipeline Health table, asset pages, or alert deep links.

### 10.1 Canvas State on Load

When the Lineage Explorer opens, the following must be true within 3 seconds:

- The root entity (pipeline, dataset, or run) is centred in the canvas
- The persona's default perspective is applied
- The persona's default depth is applied
- If entered from an alert, the failing node is selected and the details panel is open
- If entered from a dataset, the dataset perspective is active

### 10.2 Perspective Selector

A persistent control (not a modal) that switches the perspective without re-loading the page. Perspective changes are reflected in the URL so they are shareable.

Switching perspective:
- Changes which nodes are highlighted or dimmed
- Changes default depth
- Does not reset filter state
- Does not require a page reload

### 10.3 Depth Control

A stepper control (1 · 2 · 3 · 4 · 5 · All) controlling how many hops upstream and downstream are rendered. Changing depth is applied immediately. Nodes beyond the selected depth are not removed; they are replaced with a cluster placeholder showing the count of hidden nodes.

### 10.4 Run Selector

| Option | Behaviour |
|---|---|
| Latest | Renders lineage with the status of the most recent run overlaid on all nodes and edges |
| Specific Run (dropdown) | Fetches and overlays the status of the selected historical run |
| Compare Two Runs | Opens a split view: left = run A, right = run B; node status differences are highlighted |

### 10.5 Graph Layout Toggle

Three layout modes, toggled without reloading:

- **Left-to-Right** (default): Source on far left, consumers on far right; standard data-flow direction
- **Top-to-Bottom**: Source at top; useful for deep pipelines
- **Grouped**: Nodes clustered by platform or domain with visual separators

### 10.6 Canvas Toggles

Persistent toggles that filter what is drawn on the canvas:

| Toggle | Effect |
|---|---|
| Show / Hide Dataset Nodes | Removes or shows dataset nodes; edges between pipelines become direct |
| Show / Hide Task-Level Nodes | Collapses pipeline internals to a single logical node or expands to show tasks/models |
| Quality Overlay | Adds quality score badge to all dataset and pipeline nodes |
| SLA Overlay | Adds SLA status indicator to all nodes |
| Critical Path Highlight | Highlights the longest execution path in the selected run |

### 10.7 Save and Share

- **Save View:** Saves the current perspective, filters, depth, and layout as a named view. Views are accessible to the saving user and optionally shared to a team.
- **Share:** Generates a deep link encoding the current state (perspective, filters, depth, selected node, run). The link re-applies the recipient's RBAC on load.
- **Export:** Exports the visible lineage graph and node metadata as PDF or structured CSV. Export scope is limited to entities the exporting user is authorised to view.

---

## 11. Lineage Perspectives

| Perspective | Purpose | Default Depth | Nodes Highlighted | Primary Persona |
|---|---|---|---|---|
| **Pipeline** | Full execution chain — Input → Process → Output | 3 | All pipeline and dataset nodes; tasks expanded | ETL Engineer |
| **Dataset** | Dataset-to-dataset relationships; transformation edges abstracted | 3 | Dataset nodes; pipelines shown as labelled edges | Data Steward |
| **Execution** | Run-scoped with status overlay on every node and edge | All (run scope) | All run participants coloured by status | Data Operations |
| **Impact** | Downstream of a selected node; criticality-coloured | All downstream | Downstream nodes by tier; non-impacted dimmed | ETL Engineer, Data Steward |
| **Root-Cause** | Upstream from a selected failing node; failure path highlighted | 3 upstream | Failure chain highlighted; non-chain nodes dimmed | Data Operations |
| **Business** | Logical pipelines and data products only; no task-level detail | 2 | Collapsed logical pipeline and data product nodes | Data Owner |
| **Cross-Platform** | All platforms grouped and visible | 2 | Platform-grouped clusters | Platform Admin |
| **Column Lineage** | Field-to-field transformation graph within and across datasets | Dataset-scoped | Column-level nodes expanded inside dataset nodes | ETL Engineer, Data Steward |

---

## 12. Interaction: Run-Level Lineage and Execution Timeline

This view is reached from the Pipeline Health table (click latest failed run), from an alert deep link, or from the Run Selector in the Lineage Explorer.

### 12.1 Run Header

Always visible at the top of the run view:

| Element | Content |
|---|---|
| Pipeline name | Clickable — opens pipeline detail page |
| Run ID | The cross-platform correlation ID tying Airflow, dbt, and Databricks runs together |
| Aggregated run status | Succeeded / Failed / Running / Cancelled across all platforms in the run |
| Duration | Actual duration with comparison to 7-day baseline (e.g. +3m vs avg) |
| Data reliability ratio | Quality checks passed vs total evaluated (e.g. 2/3 passed) |
| Run navigation | ← Previous Run · Select Run ▼ · Next Run → · Compare Runs |

### 12.2 Lineage Graph (Run-Scoped)

- The same lineage graph as the Lineage Explorer, but every node and edge is coloured by this run's execution status
- The Execution perspective is active by default
- Skipped nodes are visually distinct from failed nodes; both are distinct from succeeded
- Clicking any node opens the details panel scoped to this run (records in/out, duration, error)

### 12.3 Execution Timeline

A Gantt-style span chart rendered below (or alongside) the lineage graph. Each row is one span.

| Element | Behaviour |
|---|---|
| Root span | First row — represents the full pipeline run wall-clock time |
| Child spans | Indented below their parent; reflects the execution hierarchy |
| Span bar | Length = duration; colour = status |
| Bottleneck indicator | Spans contributing more than 20% of total duration are marked with a flame icon |
| Concurrent spans | Parallel tasks shown as overlapping bars at the same indentation level |
| Cross-platform spans | dbt and Databricks spans are visually differentiated by platform band |
| Click on span | Selects the corresponding node in the lineage graph and opens the details panel |
| Hover on span | Shows: span name, status, start time, duration, records in/out |

### 12.4 Run Correlation Identifiers

| Identifier | Purpose |
|---|---|
| Correlation ID | Groups executions across Airflow, dbt, and Databricks into one logical run |
| Airflow DAG Run ID | Root orchestration execution |
| dbt Run ID | The dbt Cloud job execution triggered by Airflow |
| Databricks Run ID | The Databricks Workflow run triggered by Airflow |
| Dataset Version / Partition | The specific version or partition produced or consumed in this run |

When correlation cannot be established across platforms, the runs are shown as separate nodes with a "Correlation unavailable" indicator — not silently merged.

### 12.5 Input / Output Asset Panel

A tab below the timeline listing every dataset the run consumed or produced:

| Column | Description |
|---|---|
| Asset Name | Dataset name with schema path |
| Direction | Read (consumed) or Written (produced) |
| Records | Record count for this run |
| Bytes | Data volume |
| Quality Score | Quality check result scoped to this run's output |
| Version / Partition | Specific partition or write version |
| Freshness | Whether updated within expected freshness window |

---

## 13. Interaction: Impact Analysis

**Entry:** Node context menu → View Downstream Impact · or Impact perspective from perspective selector · or alert link "View Impact."

### 13.1 What the Interaction Provides

Starting from a selected node, Impact Analysis renders all downstream nodes coloured by criticality and distance from the source.

| Node State | Visual Treatment |
|---|---|
| Directly impacted (1 hop) | Fully highlighted — amber fill |
| Indirectly impacted (2+ hops) | Lighter highlight — amber border, no fill |
| Tier-1 nodes anywhere downstream | Red highlight regardless of hop distance |
| Not in downstream path | Dimmed / greyed out |

### 13.2 Impact Summary Panel

Rendered alongside the graph (not replacing it):

| Element | Content |
|---|---|
| Direct impact count | Nodes immediately downstream of the selected node |
| Total downstream count | Full downstream count across all depth levels |
| Tier breakdown | Tier-1 / Tier-2 / Tier-3 counts |
| By owning team | Grouped count of impacted nodes per team |
| SLA at risk | Downstream Tier-1 or Tier-2 nodes whose SLA falls within the expected resolution window |
| Notify owners action | Generates a pre-populated notification to owners of impacted Tier-1 and Tier-2 nodes |
| Export impact report | Structured CSV or PDF of the impact summary scoped to authorised entities |

---

## 14. Interaction: Root-Cause Investigation

**Entry:** Node context menu on a failed node → Trace Upstream Root Cause · or Root-Cause perspective from perspective selector · or alert deep link when alert type is failure.

### 14.1 What the Interaction Provides

From the selected failing node, the system expands upstream lineage (default: 3 levels) and highlights the failure chain — the ordered sequence of nodes from the most upstream failing node down to the selected failure.

Non-chain nodes are dimmed. The failure chain is rendered in the graph and also as an ordered list of **evidence cards** that appear below the graph.

### 14.2 Evidence Cards

Each node in the failure chain is represented as an evidence card in read order (most upstream first):

| Card Section | Content |
|---|---|
| Role indicator | ROOT CAUSE CANDIDATE / FAILURE PROPAGATION / BLOCKED (Skipped) |
| Node name and platform | Name, entity type, platform icon |
| Failure signal | The specific observable that indicates failure (freshness delay, quality policy result, error message) |
| Causal annotation | Human-readable statement linking this node's failure to the next node's failure |
| Actions | Open in source platform · View Policy Result · View Full Logs · View Asset Details |

### 14.3 AI-Assisted Root Cause (Where ADOC ADM is Enabled)

When ADM is enabled, an additional suggestion panel appears:

- Summarises the failure chain in plain language
- Proposes the most likely root cause with confidence level
- Suggests a remediation action
- Links to the upstream asset or source system most likely responsible

---

## 15. Interaction: Column-Level Lineage

**Entry:** Dataset node context menu → View Column Lineage · or Column Lineage perspective from perspective selector · or global search for a column name.

### 15.1 What the Interaction Provides

The canvas zooms into the selected dataset and expands each dataset node to reveal its columns. Edges between columns show the transformation applied.

Column lineage is rendered for:
- Direct field mappings (column A → column A unchanged)
- Type-cast transformations (column A → CAST as column B)
- Aggregation derivations (column A → SUM → column B)
- Multi-source joins (column A + column B → column C)

### 15.2 Column Node Attributes

| Attribute | Description |
|---|---|
| Column name | Field name within the dataset |
| Data type | Declared or inferred type |
| Transformation label | SQL function or expression applied (e.g. SUM, CAST, COALESCE) |
| Sensitivity label | PII / Confidential / Internal / Public, where catalogued |
| Quality indicator | Whether this column has an active quality check |
| Lineage source | OpenLineage parsing / SQL parsing / Manual annotation |

### 15.3 Column Search

Searching for a column name from the global search bar opens the parent dataset in Column Lineage view with the matching column highlighted and its full upstream and downstream trace rendered.

---

## 16. Node Specification

### 16.1 Node Visual Anatomy

Every node carries the following elements regardless of entity type:

| Element | Content |
|---|---|
| Platform icon | Airflow / dbt / Databricks / Delta / S3 / External |
| Entity type label | DAG · Task · Job · Model · Workflow · Dataset · Data Product |
| Name | Business or technical name — whichever is available |
| Status badge | Icon + text label (never colour alone) |
| Criticality badge | Tier 1 / Tier 2 / Tier 3, where set |
| Quality score | Percentage badge, where a quality policy is attached |
| SLA indicator | On Time / At Risk / Breached / Not Set |
| Owner | Team or individual name |
| Restricted indicator | Lock icon when the current user has partial access |

### 16.2 Node Types and Minimum Attributes

| Node Type | Minimum Visible | Additional on Hover |
|---|---|---|
| Airflow DAG | Name, status, owner, schedule summary | Namespace, last run timestamp, task count, success rate |
| Airflow Task | Name, task type icon, status | Operator, retries, start time, duration |
| dbt Job | Name, project, status | Environment, model count, last run |
| dbt Model | Name, materialization icon, status | Database, schema, execution duration |
| dbt Test | Test name, pass/fail | Affected row count, compiled SQL link |
| Databricks Workflow | Name, workspace, status | Cluster type, run duration |
| Databricks Task | Name, task type, status | Compute type, duration, error if failed |
| Dataset / Table | Name, schema, freshness, quality score | Last updated, record count, owner |
| External Source | System name, connection type | Owner, namespace |
| Data Product | Product name, health score, SLA | Owner team, constituent datasets |
| Unknown / Unresolved | Technical ID, discovery source | Last seen, unresolved reason |

### 16.3 Status Encoding

Status must be encoded with both icon and colour. Colour is never the sole indicator.

| Status | Icon | Colour |
|---|---|---|
| Succeeded | ✓ | Green |
| Failed | ✗ | Red |
| Running | ► (animated) | Blue |
| Delayed / At Risk | ⚠ | Orange |
| Skipped | — | Grey |
| Unknown | ? | Light grey |

---

## 17. Edge Specification

### 17.1 Edge Types

| Edge | Meaning | Visual |
|---|---|---|
| Orchestrates | Airflow DAG controls another pipeline | Solid arrow |
| Triggers | Airflow task starts a dbt job or Databricks Workflow | Solid bold arrow |
| Executes | Job executes a model or notebook | Dashed arrow |
| Reads | Pipeline / task consumes a dataset | Arrow from dataset to pipeline |
| Writes | Pipeline / task creates or updates a dataset | Arrow from pipeline to dataset |
| Transforms | Dataset derived from another dataset | Curved arrow between datasets |
| Depends On | Entity depends on another completing first | Dotted arrow |
| Column Derives From | Field in one dataset maps to a field in another | Thin line between column nodes |
| Unknown | Discovered relationship not yet classified | Grey dotted arrow |

### 17.2 Run-Status Edge Overlay

When a run is selected, edges carry the data-flow status of that run:

| State | Visual |
|---|---|
| Successful flow | Green edge |
| Failed flow | Red edge, broken animation |
| Skipped / not executed | Grey edge |
| Partial flow (quality warning) | Orange edge |

### 17.3 Edge Detail on Click

Clicking an edge shows a small popover with:

| Attribute | Description |
|---|---|
| Source and Target | Entity names and types |
| Relationship Type | Reads / Writes / Triggers / Executes / Transforms / Depends On |
| Discovery Source | OpenLineage / Platform API / Scanner / Manual |
| First Seen | When first detected |
| Last Seen | Most recent confirmed execution |
| Run Reference | Pipeline run where this edge was last observed |
| Data Volume | Records or bytes transferred in the most recent run, where available |

---

## 18. Data Quality Integration

Data quality is embedded into lineage — not a separate view. Every node shows observable health in-line.

### 18.1 Quality Score Overlay

When quality overlay is enabled, every dataset node shows a quality score badge (e.g. 98.4%). Every pipeline node shows the data reliability score from executed policies. Nodes with no quality policies show an **"Unmonitored"** indicator.

### 18.2 Quality Signals by Node Type

| Node Type | Signal Shown |
|---|---|
| Dataset node | Overall quality score (% checks passed), freshness status |
| dbt Model node | Test pass/fail count, row count, link to failed SQL |
| Airflow Task node | Records in vs records out, quality automation result |
| Databricks Task node | Records processed, reconciliation result if configured |

### 18.3 Hard-Linked vs Soft-Linked Policies

| Type | Meaning in Lineage |
|---|---|
| **Hard-Linked** | Policy runs with this pipeline. Score reflects this specific run's data. Shown as solid score badge. |
| **Soft-Linked** | Policy has its own schedule. Score reflects most recent policy execution after this run. Shown with a "~" indicator to signal approximate scope. |

### 18.4 Policies Tab in Details Panel

When a node is selected, the Policies tab shows:
- Policy name and type (Data Quality / Reconciliation / Schema Drift / Data Drift)
- Last execution status and timestamp
- Pass/fail count
- Affected row count for failed checks
- Link to full policy execution report

---

## 19. Node and Edge Interaction Behaviours

### 19.1 Node Interactions

| Interaction | Behaviour |
|---|---|
| Hover | Tooltip: status, owner, last run timestamp, input count, output count, quality score |
| Single click | Opens the details panel for the node; graph remains unchanged |
| Double click | Opens the full pipeline or asset detail page in a new tab |
| Right-click / context menu | Shows contextual actions (see 19.2) |
| Expand | Reveals internal tasks, models, or notebooks within a pipeline node |
| Collapse | Returns a pipeline to its logical view |
| Focus | Re-centres the graph on the selected node and resets visible depth relative to it |
| Pin | Keeps a node visible even when it falls outside the current depth filter |

### 19.2 Node Context Menu Actions

| Action | Available On | Behaviour |
|---|---|---|
| View Details | All | Opens / updates the details panel |
| Trace Upstream Root Cause | Any node | Switches to Root-Cause perspective; upstream chain expanded |
| View Downstream Impact | Any node | Switches to Impact perspective; downstream impact rendered |
| View Column Lineage | Dataset nodes | Switches to Column Lineage perspective |
| Open in Source Platform | Pipeline / task nodes | Opens entity in Airflow, dbt Cloud, or Databricks UI |
| Open in Data Catalog | Dataset nodes | Opens asset in the data catalog |
| View All Runs | Pipeline nodes | Opens run history for the pipeline |
| View Alerts | Any node with alerts | Opens alert list scoped to this node |
| Share This View | All | Copies deep link to the current node's lineage context |

### 19.3 Restricted Nodes

When a user encounters a node they are not authorised to view:
- The node is rendered as a masked boundary node with a lock icon
- The node name is replaced with "Restricted Entity"
- Edges to and from the restricted node are shown, but no metadata is surfaced
- A tooltip reads: "You do not have access to view this asset"
- No restricted metadata ever reaches the frontend payload

---

## 20. Large Graph Handling

| Scenario | Behaviour |
|---|---|
| More than 50 nodes | Nodes clustered by domain or platform; each cluster is expandable with a count badge |
| More than 200 edges | Related edges bundled into a single thick arrow with a count badge |
| Deep lineage (5+ levels) | Additional levels load progressively on explicit user request ("Load 2 more levels") |
| High-degree node (20+ connections) | Immediate connections shown first; remaining shown behind an expand control |
| Circular dependency | Cycle highlighted in red; "View Cycle" button opens a focused cycle-only subgraph |
| Cross-domain lineage | Nodes grouped by domain with visual domain separators |
| Repeated micro-pipeline steps | Collapsed into a single logical pipeline node by default |

Server-side filtering and progressive loading are mandatory. The frontend must render the initial visible portion before the full graph is available.

---

## 21. Search and Navigation

### 21.1 Global Search

Search is accessible from the global header on all screens. Results are tenant-aware and RBAC-filtered.

| Capability | Specification |
|---|---|
| Searchable entities | Pipeline, DAG, Task, Job, Model, Workflow, Dataset, Column, Tag, Owner, Team |
| Auto-suggestion | Up to 10 results in a dropdown, grouped by entity type |
| Fuzzy matching | Partial name matches return results |
| Column search | Returns parent dataset, opens Column Lineage perspective with column highlighted |
| Owner / team search | Returns all entities owned by the person or team |
| Tag search | Returns all entities with the matching tag |
| Recent searches | Last 5 searches shown in the dropdown |

### 21.2 Navigation Behaviour

| Behaviour | Specification |
|---|---|
| Breadcrumb | Every screen shows: Domain → Platform → Entity as a navigable breadcrumb |
| Deep links | Every screen, perspective, run, and selected node has a stable, bookmarkable URL |
| Context preservation | Filters, depth, run, and time range are preserved when navigating between nodes |
| Back navigation | Browser back returns to the previous graph state without context loss |
| Source navigation | Opens the selected entity in its native platform (Airflow / dbt Cloud / Databricks) |

---

## 22. Empty and Error States

| Scenario | Behaviour |
|---|---|
| No lineage found | "No lineage discovered. Discovery status: [Pending / Not configured]." Link to integration status. |
| Partial lineage — upstream missing | Show known lineage; mark upstream boundary with a dashed node labelled "Unknown upstream" |
| Partial lineage — downstream missing | Show known lineage; mark boundary with "Consumers not yet discovered" |
| Restricted entity in path | Masked boundary node with lock icon; no metadata surfaced |
| Integration unavailable | Last-known lineage shown with banner: "Lineage from [Platform] is stale. Last synced: [timestamp]." |
| Missing run correlation | Runs shown as separate nodes with "Correlation unavailable" tooltip — not silently merged |
| Missing dataset metadata | Dataset node shown with warning badge; technical identifier only |
| Graph load failure | Current graph preserved; retry control shown; canvas not blanked |
| Stale lineage | Banner with last refresh timestamp and "Refresh Now" action |

---

## 23. Organizational Metadata and Filtering

### 23.1 Organizational Metadata Carried on All Nodes

| Group | Attributes | Source |
|---|---|---|
| Tenant | Tenant ID, Tenant Name | Deployment configuration |
| Organization | Division, Department, Business Unit | IAM groups, Metadata Registry |
| Domain | Business Domain, Data Domain, Subdomain | Tags, Catalog, Metadata Registry |
| Team | Owning Team, Operating Team, Support Team | IAM groups, Pipeline metadata |
| Ownership | Technical Owner, Data Owner, Data Steward | Catalog, Pipeline metadata |
| Namespace | Workspace, Catalog, Schema, Bucket, DAG Namespace | Platform API, OpenLineage |
| Tags | System-generated and user-defined | Pipeline metadata, Catalog, Scanner |
| Criticality | Tier 1 / Tier 2 / Tier 3 | Manual assignment, Catalog |

### 23.2 Filter Dimensions

All filter values are scoped to the current user's authorised entities before being presented.

| Filter | Values | Multi-select |
|---|---|---|
| Platform | Airflow · dbt · Databricks · Delta/S3 · External | Yes |
| Entity Type | DAG · Task · Job · Model · Workflow · Dataset | Yes |
| Domain | Authorised business domains | Yes |
| Team / Owner | Authorised teams and owners | Yes |
| Status | Succeeded · Failed · Running · Delayed · Skipped · Unknown | Yes |
| Criticality | Tier 1 · Tier 2 · Tier 3 | Yes |
| SLA Status | On Time · At Risk · Breached · Not Set | Yes |
| Tags | System and custom tags | Yes |
| Time Range | Last 1h · 6h · 24h · 7d · 30d · Custom · Specific Run | Single |
| Lineage Depth | 1 · 2 · 3 · 4 · 5 · All | Single |
| Quality Score | Any · Below 95% · Below 80% · Unmonitored | Single |
| Alert Severity | Critical · High · Medium · Low · None | Yes |

Filter state is persisted in the page URL for shareability and bookmarking.

---

## 24. Tenancy and Access Control

| Requirement | Specification |
|---|---|
| Tenant isolation | Users see only entities belonging to authorised tenants; enforced at the API layer, not in the UI |
| Node authorisation | Each pipeline and dataset node supports individual RBAC |
| Edge authorisation | Relationships must not expose metadata of unauthorised source or target entities |
| Masked boundary | Unauthorised entities shown as locked boundary nodes; no metadata surfaced |
| Cross-tenant access | Disabled by default; requires explicit admin enablement |
| Shared links | Deep links re-apply the receiving user's permissions on load; no metadata leaks |
| Export control | Exports contain only entities the exporting user is authorised to see |
| Column sensitivity | PII or confidential columns masked or hidden based on data access role |
| Audit logging | All node access events, searches, exports, and restricted-asset views recorded |

---

## 25. Logs, Events, and Metrics Panel

The details panel slides in from the right when a node or edge is selected. It occupies approximately 30% of the canvas width and does not replace the graph.

### 25.1 Panel Tabs

| Tab | Content |
|---|---|
| Overview | Name, platform, entity type, owner, domain, tags, criticality, SLA, discovery source |
| Run Status | Current status, duration, start/end time, deviation from baseline |
| Inputs / Outputs | Datasets read and written in this run; record counts and partition versions |
| Logs | Error summary from the most recent failure; deep link to full logs in the source platform |
| Events | Chronological list: start, complete, retry, failed, SLA breach, schema change |
| Policies | Linked quality policies, last execution status, reliability score |
| Metrics | Records in/out, bytes, duration trend, success rate (sparklines) |
| Alerts | Open alerts scoped to this node, grouped by severity |

### 25.2 Metrics Shown

| Category | Metrics |
|---|---|
| Execution | Duration (current + 7-day trend), queue time, retry count, success rate |
| Data | Records read, records written, bytes read, bytes written |
| Freshness | Last update, expected frequency, freshness delay |
| Reliability | 7-day reliability score, 30-day SLA attainment, mean time to recovery |
| Quality | Quality score (latest + 7-day trend), policy pass rate, test failure count |
| Lineage | Upstream count, downstream count, impacted dataset count |

Summarised logs are shown in-panel. Full logs are always accessed via a deep link to the source platform.

---

## 26. Non-Functional Requirements

| Area | Requirement |
|---|---|
| **Performance** | Summary cards: load ≤ 2s. Lineage graph (≤50 nodes): initial render ≤ 3s. Additional nodes load progressively without blocking the initial view. |
| **Scalability** | Backend supports server-side filtering, clustering, and progressive loading for graphs with more than 500 nodes. Frontend renders clusters, not raw node lists, at this scale. |
| **Accessibility** | WCAG 2.1 AA. Status, criticality, and severity paired with icon or text — never colour alone. |
| **Responsiveness** | Desktop (1440px+) is the primary target. Large tablet (1024px) supported with a simplified layout. |
| **Consistency** | Node and relationship definitions are identical across all perspectives and platforms. |
| **Traceability** | Every node and edge displays its discovery source (OpenLineage / API / Scanner / Manual). |
| **Security** | Unauthorised metadata never reaches the browser. All filtering and RBAC enforced at the API layer. |
| **Availability** | When a source platform integration is unavailable, the last-known lineage is shown with a staleness banner. No blank canvas. |
| **Deep Links** | Every screen, perspective, run, and selected node has a stable, bookmarkable, RBAC-respecting URL. |
| **Audit** | All access events, exports, and restricted-asset view attempts are logged and attributed to the authenticated user. |

---

## 27. Acceptance Criteria

Criteria are organised by persona goal and are directly testable.

### Goal 1 — Data Operations: Alert to root cause without leaving the platform

| ID | Criterion |
|---|---|
| LIN-OPS-01 | An alert deep link opens the run-level lineage of the specific failed run with the failing node pre-selected and its error summary visible without additional navigation |
| LIN-OPS-02 | From the failing node, the engineer switches to Root-Cause perspective in one action and sees the upstream failure chain with evidence cards |
| LIN-OPS-03 | The execution timeline shows spans across Airflow, dbt, and Databricks correlated under a single run, with skipped nodes distinguishable from failed nodes |
| LIN-OPS-04 | From the root-cause view, the engineer sees the downstream blast radius: count of impacted datasets by criticality tier |
| LIN-OPS-05 | A shareable deep link is generated in one action and re-applies the recipient's RBAC on load |

### Goal 2 — ETL Engineer: Pre-change impact analysis before deployment

| ID | Criterion |
|---|---|
| LIN-ENG-01 | An engineer finds any dbt model, DAG, or Databricks Workflow and opens its lineage within 2 interactions via global search |
| LIN-ENG-02 | The Pipeline perspective shows the full Input → Process → Output chain with all tasks and models expanded by default |
| LIN-ENG-03 | Each downstream node displays its quality score and SLA status without opening the details panel |
| LIN-ENG-04 | Column-level lineage is accessible from any dataset node and shows field-to-field transformations including aggregations and joins |
| LIN-ENG-05 | The Impact Analysis panel shows: total downstream count, Tier-1 nodes at risk, and owning teams |

### Goal 3 — Data Steward: Dataset audit with ownership and quality context

| ID | Criterion |
|---|---|
| LIN-STW-01 | Opening a dataset from the catalog activates the Dataset perspective with dataset-to-dataset relationships as the primary view |
| LIN-STW-02 | Transformation pipelines are shown as labelled edges; clicking an edge reveals pipeline name, owner, and last run status without expanding into tasks |
| LIN-STW-03 | Freshness status is visible on every dataset node without opening the details panel |
| LIN-STW-04 | All active quality policies and their most recent results are visible in the node details panel |
| LIN-STW-05 | Lineage can be exported as PDF containing only entities within the steward's authorised domain |

### Goal 4 — Data Owner: Data product health in business language

| ID | Criterion |
|---|---|
| LIN-OWN-01 | The Business perspective shows collapsed logical pipelines with business names; no task-level detail visible by default |
| LIN-OWN-02 | Each logical pipeline node shows: health score, SLA status, and owner team |
| LIN-OWN-03 | A data owner understands the full lineage of their data product without expanding any technical nodes |

### Goal 5 — Cross-platform run correlation

| ID | Criterion |
|---|---|
| LIN-COR-01 | An Airflow DAG run and the dbt and Databricks runs it triggers are shown as a single correlated execution under one root span |
| LIN-COR-02 | The correlation ID is visible in the run header and in each correlated span |
| LIN-COR-03 | When correlation is unavailable, runs are shown as separate nodes with a "Correlation unavailable" indicator — never silently merged |

### Goal 6 — Access control is enforced without information leakage

| ID | Criterion |
|---|---|
| LIN-SEC-01 | A user cannot see any node, edge, or metadata belonging to an unauthorised tenant — enforced at the API layer |
| LIN-SEC-02 | Restricted nodes in an otherwise accessible graph are shown as masked boundary nodes — not silently removed |
| LIN-SEC-03 | A shared deep link re-applies the recipient's RBAC; a user with fewer permissions sees a reduced view |
| LIN-SEC-04 | Exports contain only entities the exporting user is authorised to view |
| LIN-SEC-05 | All node access events, exports, and restricted-asset attempts are recorded in the audit log |

---

*Document version: 2.1 — Revised for interaction-first specification, merged persona table, and persona-specific lineage models.*
*Owner: Platform Product & Architecture Chapter — IDAF*

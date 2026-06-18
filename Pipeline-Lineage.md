# End-to-End Pipeline Lineage Monitoring — UX Specification

**Document Version:** 2.0  
**Status:** Draft for Review  
**Platform:** IDAF Data Observability — Powered by Acceldata ADOC  
**Stack:** Apache Airflow · dbt Cloud · Databricks Workflows · AWS · Delta Lake  

---

## Table of Contents

1. [Document Purpose and Design Philosophy](#1-document-purpose-and-design-philosophy)
2. [Scope](#2-scope)
3. [Supported Platforms and Entities](#3-supported-platforms-and-entities)
4. [Lineage Conceptual Model](#4-lineage-conceptual-model)
5. [User Personas — Goals and Pain Points](#5-user-personas--goals-and-pain-points)
6. [Jobs-to-Be-Done by Persona](#6-jobs-to-be-done-by-persona)
7. [User Journey Maps](#7-user-journey-maps)
8. [Navigation Architecture and Entry Points](#8-navigation-architecture-and-entry-points)
9. [Screen 1 — Pipeline Health Command Center](#9-screen-1--pipeline-health-command-center)
10. [Screen 2 — Lineage Explorer Canvas](#10-screen-2--lineage-explorer-canvas)
11. [Lineage Perspectives](#11-lineage-perspectives)
12. [Lineage Node Specification](#12-lineage-node-specification)
13. [Edge Specification](#13-edge-specification)
14. [Screen 3 — Run-Level Lineage and Execution Timeline](#14-screen-3--run-level-lineage-and-execution-timeline)
15. [Screen 4 — Impact Analysis View](#15-screen-4--impact-analysis-view)
16. [Screen 5 — Root-Cause Investigation View](#16-screen-5--root-cause-investigation-view)
17. [Column-Level Lineage](#17-column-level-lineage)
18. [Data Quality Integration in Lineage](#18-data-quality-integration-in-lineage)
19. [Node and Edge Interactions](#19-node-and-edge-interactions)
20. [Large Graph Handling](#20-large-graph-handling)
21. [Search and Navigation](#21-search-and-navigation)
22. [Empty and Error States](#22-empty-and-error-states)
23. [Organizational Metadata](#23-organizational-metadata)
24. [Filtering Requirements](#24-filtering-requirements)
25. [Tenancy and Access Control](#25-tenancy-and-access-control)
26. [Logs, Events, and Metrics Panel](#26-logs-events-and-metrics-panel)
27. [Micro-Frontend Architecture](#27-micro-frontend-architecture)
28. [Non-Functional UX Requirements](#28-non-functional-ux-requirements)
29. [Lineage Relationship Reference](#29-lineage-relationship-reference)
30. [Acceptance Criteria](#30-acceptance-criteria)

---

## 1. Document Purpose and Design Philosophy

### 1.1 Purpose

This document specifies the UI/UX requirements for the **End-to-End Pipeline Lineage Monitoring** capability within the IDAF Data Observability platform, built on Acceldata ADOC. It provides a complete blueprint covering screens, interactions, persona goals, user journeys, and acceptance criteria.

The specification goes beyond describing what lineage shows. It prescribes **how each persona reaches lineage, what they are trying to accomplish, and what the UI must do to get them to their goal as quickly as possible.**

### 1.2 Design Philosophy

The following principles govern all design decisions in this specification.

| Principle | Statement |
|---|---|
| **Goal First** | Every screen exists to serve a specific persona goal. UI elements that do not advance a goal are noise. |
| **Monitoring Before Exploration** | Lineage must first tell users *something is wrong or healthy*, then let them explore why. |
| **Shortest Path to Insight** | A user investigating a pipeline failure must reach the root cause in the fewest possible steps. |
| **Context is King** | When a user clicks a node, they must understand its status, ownership, and data health without switching tools. |
| **Progressive Disclosure** | Show summarised information first. Reveal detail only when the user requests it. |
| **Data Quality is Part of Lineage** | A lineage graph without quality signals is incomplete. Every node carries observable health. |
| **Alert-Driven Entry** | Lineage must be reachable directly from an alert notification, with context pre-loaded. |
| **Role-Sensitive Defaults** | The default view, depth, and detail level must match the persona who is logged in. |
| **Accessibility** | Status, severity, and relationships must never be communicated by colour alone. |

---

## 2. Scope

### 2.1 In Scope

| Capability | Description |
|---|---|
| E2E pipeline-to-pipeline lineage | Cross-platform lineage across Airflow, dbt, and Databricks |
| Pipeline-to-data lineage | Which pipeline reads and writes which dataset |
| Dataset-to-dataset lineage | Upstream and downstream data dependencies |
| Run-level lineage | Lineage scoped to a specific execution |
| Execution timeline | Span and task-level duration visualization |
| Impact analysis | Downstream impact of a failure or schema change |
| Root-cause investigation | Upstream tracing from a failed node |
| Column-level lineage | Field-to-field transformation tracing |
| Data quality overlay | Quality scores and policy results on lineage nodes |
| Persona-based views | Role-sensitive default perspectives |
| Alert-driven entry | Opening lineage directly from an alert |
| Cross-platform run correlation | Linking Airflow, dbt, and Databricks runs |
| SLA and criticality tracking | SLA breach indicators on pipeline and dataset nodes |
| Organizational metadata | Domain, team, owner, namespace, and tags |
| Tenancy and access control | Tenant-isolated, RBAC-enforced lineage |
| Logs, events, and metrics | Contextual operational data inside lineage |
| Large graph handling | Clustering, progressive loading, and summarized views |
| Export and share | Lineage export and shareable deep links |

### 2.2 Out of Scope

| Item |
|---|
| Pipeline scheduling configuration |
| Data quality rule authoring |
| Infrastructure administration |
| Complete log analytics and log management |
| Business rule management |
| Data classification authoring |
| Environment comparison (sandbox versus production) |

---

## 3. Supported Platforms and Entities

| Platform | Supported Entities | Integration Method |
|---|---|---|
| Apache Airflow | DAG, DAG run, task, task instance | OpenLineage, ADOC SDK |
| dbt Cloud | Project, environment, job, run, model, test, source | dbt Cloud API connector |
| Databricks | Workspace, Workflow, job, run, task, notebook, query | OpenLineage, Databricks API |
| Delta Lake / AWS S3 | Catalog, schema, table, view, file, partition, storage location | Unity Catalog, scanner |
| External sources | JDBC source, S3 bucket, API endpoint, SaaS system | Manual registration, scanner |

Airflow must always be represented as the orchestration layer when it triggers dbt jobs or Databricks Workflows. The Airflow DAG run is the root of the cross-platform run correlation.

---

## 4. Lineage Conceptual Model

### 4.1 Detailed Technical Lineage

```
External Source / S3 / JDBC
        │
        ▼
  ┌─────────────────────────────────────────────────────┐
  │             Airflow DAG (Orchestration Layer)         │
  │   ┌────────────┐    ┌────────────┐   ┌────────────┐  │
  │   │  Task A    │───▶│  Task B    │──▶│  Task C    │  │
  │   │ (Ingest)   │    │ (Trigger)  │   │ (Monitor)  │  │
  └───┴─────┬──────┴────┴─────┬──────┴───┴────────────┘──┘
            │                 │
            ▼                 ▼
     dbt Cloud Job     Databricks Workflow
        │                    │
        ▼                    ▼
   dbt Model 1→2→N    Databricks Task 1→N
        │                    │
        └──────────┬──────────┘
                   ▼
         Output Dataset (Delta Table)
                   │
                   ▼
        Downstream Consumer Pipelines
        BI Tools / ML Models / APIs
```

### 4.2 Collapsed Business Lineage

```
Source System
     │
     ▼
Logical Pipeline  ←── Health: ● SLA: ✓  Owner: Team A
     │
     ▼
Data Product / Output Dataset
     │
     ▼
Consuming Applications
```

The logical pipeline node preserves internal references to Airflow, dbt, and Databricks components. A user can expand it to reveal the technical layer on demand.

### 4.3 Run-Level Execution Model

Each pipeline run is modelled as a tree of **spans**. A span represents a unit of work. Spans carry timing, status, input assets, output assets, and custom metadata.

```
DAG Run (Root Span)
├── Task A: Ingest (Span)
│     ├── Input:  s3://raw/orders/dt=2026-06-18
│     └── Output: catalog.raw.orders
├── Task B: Trigger dbt Job (Span)
│     └── dbt Run (Child Pipeline Root)
│           ├── dbt model: stg_orders (Span)
│           ├── dbt model: int_orders (Span)
│           └── dbt model: fct_orders (Span)
│                 ├── Input:  catalog.raw.orders
│                 └── Output: catalog.gold.fct_orders
└── Task C: Trigger Databricks Workflow (Span)
      └── Databricks Run (Child Pipeline Root)
            ├── Task: Validate (Span)
            └── Task: Publish (Span)
```

---

## 5. User Personas — Goals and Pain Points

This section defines who uses the lineage system, what they are fundamentally trying to achieve, and what obstacles they currently face. Every screen in this specification is designed around one or more of these personas.

---

### Persona 1 — Data Operations Engineer

| Attribute | Detail |
|---|---|
| **Role** | On-call and operational pipeline support |
| **Primary Goal** | Detect and resolve pipeline failures before they impact downstream consumers |
| **Secondary Goals** | Understand the blast radius of a failure; communicate status to stakeholders; prevent repeat incidents |
| **Key Question** | *"Something failed — what broke, what is affected, and who do I tell?"* |
| **Current Pain Points** | Jumps between Airflow, dbt Cloud, Databricks, and CloudWatch to piece together what happened. No single view of cross-platform run correlation. Cannot quickly identify which downstream datasets are at risk. |
| **Success State** | Within 5 minutes of an alert, can identify the failing node, its error, the upstream cause, and the impacted downstream datasets — without leaving the observability platform. |
| **Preferred Entry Point** | Alert notification → Run-level lineage of the specific failed run |
| **Default Perspective** | Execution view with root-cause tracing enabled |

---

### Persona 2 — ETL Pipeline Engineer

| Attribute | Detail |
|---|---|
| **Role** | Builds and maintains Airflow DAGs, dbt models, and Databricks Workflows |
| **Primary Goal** | Understand the full dependency chain of a pipeline before making changes |
| **Secondary Goals** | Validate that a new build introduces no unintended side effects; trace where a transformation originates; check run history for regressions |
| **Key Question** | *"If I change this dbt model, what else breaks?"* |
| **Current Pain Points** | dbt lineage is visible in dbt Cloud but disconnected from Airflow and Databricks context. Cannot see data asset health alongside pipeline structure. Column-level impact is not visible. |
| **Success State** | Before deploying a change, can see every downstream model, pipeline, and dataset that depends on the affected node — with quality and SLA signals — on a single canvas. |
| **Preferred Entry Point** | Search for pipeline or model by name → Detailed technical lineage |
| **Default Perspective** | Pipeline and dataset lineage — detailed technical view |

---

### Persona 3 — Data Steward

| Attribute | Detail |
|---|---|
| **Role** | Owns data quality, governance, and metadata for a business domain |
| **Primary Goal** | Know whether a critical dataset is trustworthy and understand where it comes from |
| **Secondary Goals** | Identify which pipelines are producing or consuming a dataset; enforce ownership and SLA expectations; trace PII or sensitive data fields |
| **Key Question** | *"Who is writing to this table, when was it last updated, and is the data reliable?"* |
| **Current Pain Points** | Lineage tools show technical pipeline names with no business context. Cannot filter to their domain. Cannot see quality results alongside lineage. |
| **Success State** | Can open any dataset in their domain and see its full producer and consumer lineage, with quality scores, ownership, freshness, and SLA status — all in one view. |
| **Preferred Entry Point** | Data catalog asset page → Dataset lineage |
| **Default Perspective** | Dataset-centric lineage with quality overlay |

---

### Persona 4 — Data Owner / Product Owner

| Attribute | Detail |
|---|---|
| **Role** | Business sponsor of a data product or reporting domain |
| **Primary Goal** | Know whether their data products are being delivered on time and are reliable |
| **Secondary Goals** | Understand organizational ownership; assess the risk of upstream dependency changes; communicate data product health to business stakeholders |
| **Key Question** | *"Is my data product healthy? What is the risk if this upstream pipeline fails?"* |
| **Current Pain Points** | Cannot understand lineage graphs without deep technical knowledge. No business-language summary of pipeline health. |
| **Success State** | Can see a collapsed logical lineage of their data product, with a health score, SLA status, and owner attribution — without needing to understand Airflow or dbt. |
| **Preferred Entry Point** | Data product page → Business lineage view |
| **Default Perspective** | Collapsed business lineage with health summary |

---

### Persona 5 — Platform Administrator

| Attribute | Detail |
|---|---|
| **Role** | Operates and governs the IDAF Lakehouse platform |
| **Primary Goal** | Maintain complete, accurate lineage coverage across all tenants and platforms |
| **Secondary Goals** | Identify unresolved or orphaned nodes; ensure integration health; monitor lineage data quality and freshness; manage cross-tenant access |
| **Key Question** | *"How complete is our lineage coverage, and are there gaps?"* |
| **Current Pain Points** | No single view of lineage coverage across platforms and tenants. Unresolved nodes are hard to find and attribute. |
| **Success State** | Can see a cross-platform, cross-tenant lineage coverage dashboard with gap indicators, unresolved node counts, and integration health — and drill into any gap. |
| **Preferred Entry Point** | Admin home → Cross-platform lineage coverage view |
| **Default Perspective** | Cross-platform admin view |

---

### Persona 6 — Support / Incident Responder

| Attribute | Detail |
|---|---|
| **Role** | Responds to escalated incidents from business teams |
| **Primary Goal** | Quickly understand which team owns a failing pipeline and what its downstream impact is |
| **Secondary Goals** | Produce an incident timeline; share lineage context with relevant engineering teams; link lineage evidence to an incident ticket |
| **Key Question** | *"Who do I escalate to and what is broken?"* |
| **Current Pain Points** | Cannot navigate technical lineage tools without engineering knowledge. No easy way to share a lineage view with a specific team. |
| **Success State** | From an incident ticket or alert link, can open a summary lineage view showing the failing node, its owner, and the list of impacted downstream consumers — with a share link for engineering teams. |
| **Preferred Entry Point** | Incident alert → Lineage summary with owner and impact |
| **Default Perspective** | Incident lineage summary view |

---

## 6. Jobs-to-Be-Done by Persona

A **job-to-be-done** is the specific task a user needs the UI to complete. Each JTBD has a trigger, a success condition, and a failure mode the UI must prevent.

| Persona | Job | Trigger | Success Condition | UI Failure Mode to Prevent |
|---|---|---|---|---|
| Data Operations | Identify the root cause of a pipeline failure | PagerDuty / Slack alert received | Root cause node and error identified within 5 minutes | Forcing the user to open three separate tools to correlate a cross-platform failure |
| Data Operations | Assess blast radius of a failure | Failed run identified | All downstream impacted datasets listed with criticality | Showing only immediate downstream neighbours |
| ETL Engineer | Pre-change impact analysis | Before deploying a dbt or Airflow change | All downstream dependents visible with quality and SLA | Showing lineage without data asset health context |
| ETL Engineer | Validate a completed pipeline run | Deployment or scheduled run completes | All tasks, models, and output datasets shown with status | Showing only pipeline-level status without asset-level detail |
| Data Steward | Audit dataset producers and consumers | Governance review or data request | Full producer/consumer chain visible with ownership | Showing pipelines without business ownership context |
| Data Steward | Trace a PII field across pipelines | Compliance audit | Column-level lineage from source to reporting table | Showing only table-level lineage |
| Data Owner | Review data product health | Morning check or business review | SLA status, freshness, and health score in one view | Presenting a technical graph that requires engineering knowledge to interpret |
| Platform Admin | Identify lineage coverage gaps | Weekly platform review | List of unresolved nodes and integration failures | Hiding unresolved or incomplete nodes from the graph |
| Support | Identify pipeline owner and escalation path | Business escalation received | Owner team visible within 60 seconds of opening lineage | Lineage that shows no ownership information |
| Support | Generate shareable incident evidence | Incident in progress | Shareable lineage link with access-controlled view | Requiring engineering knowledge to share a lineage view |

---

## 7. User Journey Maps

### 7.1 Data Operations: Alert to Root Cause

This is the most critical end-to-end flow in the system.

```
Step 1: Alert Received
        │
        │  [Slack or PagerDuty alert fires]
        │  "Pipeline: customer_orders_etl | Status: FAILED | Severity: P1"
        │  [Alert contains deep link to run-level lineage]
        ▼
Step 2: Run-Level Lineage Opens — Pre-loaded Context
        │
        │  [Screen shows: Run header with DAG name, run ID, failure timestamp]
        │  [Execution Timeline shows red span at dbt model: stg_orders — FAILED]
        │  [Lineage graph centered on failing node]
        │  [Details panel auto-opens with error summary]
        ▼
Step 3: Review Error Details
        │
        │  [Error message, failed SQL or task log summary visible without leaving screen]
        │  [Node shows: Records read: 1.2M | Records written: 0 | Duration: 3m 41s]
        │  [Quality policy result: FAILED — Null rate on order_id exceeded threshold]
        ▼
Step 4: Trace Upstream
        │
        │  [User clicks "Trace Upstream" button or selects Root-Cause perspective]
        │  [Graph expands upstream from the failing node]
        │  [Upstream Airflow task: ingest_orders — shown as SUCCEEDED]
        │  [Source dataset: s3://raw/orders — shown with freshness warning]
        │  [Tooltip: "Last updated 4h 12m ago — expected every 2 hours"]
        ▼
Step 5: Identify Impact
        │
        │  [User clicks "View Impact" or switches to Impact perspective]
        │  [Downstream datasets and pipelines highlighted]
        │  [Impact summary: 3 downstream pipelines, 2 Tier-1 datasets at risk]
        │  [Impacted team: Analytics Platform — contact shown]
        ▼
Step 6: Communicate and Escalate
        │
        │  [User copies shareable deep link with current lineage view]
        │  [Link respects the recipient's access permissions]
        │  [User optionally exports impact summary as PDF or CSV]
        ▼
Step 7: Resolution Confirmed
        │
        │  [On re-run, lineage updates in near-real-time]
        │  [All nodes show: SUCCEEDED]
        │  [SLA breach indicator resolves if within recovery window]
```

---

### 7.2 ETL Engineer: Pre-Change Impact Analysis

```
Step 1: Engineer Searches for Target Model
        │
        │  [Global search: "fct_orders"]
        │  [Autocomplete shows: dbt model | catalog.gold.fct_orders | Owner: Data Engineering]
        ▼
Step 2: Lineage Explorer Opens — Pipeline Perspective
        │
        │  [fct_orders is centred in the graph]
        │  [Upstream lineage shows: stg_orders → int_orders → fct_orders]
        │  [Downstream lineage shows: 4 downstream datasets, 2 pipelines, 1 BI connection]
        ▼
Step 3: Assess Downstream Impact
        │
        │  [User switches depth to "All downstream"]
        │  [Impact view activated — downstream nodes coloured by criticality]
        │  [Tier-1 dataset: rpt_customer_revenue highlighted]
        │  [SLA: expected by 06:00 daily — currently at risk]
        ▼
Step 4: Column-Level Trace
        │
        │  [User clicks "Column Lineage" on fct_orders]
        │  [Column: order_total → upstream transformations listed]
        │  [Source: raw.orders.amount → sum aggregation in int_orders → fct_orders.order_total]
        │  [Downstream: rpt_customer_revenue.revenue ← fct_orders.order_total]
        ▼
Step 5: Validate and Proceed
        │
        │  [Engineer confirms no unintended downstream dependency found]
        │  [Or: Engineer flags dependency to owner before deploying change]
```

---

### 7.3 Data Steward: Dataset Audit

```
Step 1: Steward Opens Dataset from Catalog
        │
        │  [From data catalog asset page for catalog.gold.fct_orders]
        │  [Clicks "View Lineage" action]
        ▼
Step 2: Dataset-Centric Lineage Opens
        │
        │  [fct_orders is centred in graph]
        │  [Dataset perspective activated by default]
        │  [Producers visible on left: 3 pipeline nodes]
        │  [Consumers visible on right: 4 downstream nodes]
        ▼
Step 3: Review Ownership and Freshness
        │
        │  [Node panel shows: Owner: Data Engineering | Steward: Jane D.]
        │  [Freshness: Last updated 45 min ago | Expected: every 2 hours | Status: On Time]
        │  [Quality Score: 98.4% — last 7 days]
        ▼
Step 4: Review Quality Context
        │
        │  [Steward opens Policies tab in details panel]
        │  [3 active policies: completeness, referential integrity, freshness]
        │  [All passing — 1 warning on row count variance]
        ▼
Step 5: Export Lineage Evidence
        │
        │  [Steward exports lineage as PDF for governance review]
        │  [Export respects RBAC — contains only authorized entities]
```

---

## 8. Navigation Architecture and Entry Points

### 8.1 Primary Entry Points

| Entry Point | Location | Context Carried Into Lineage |
|---|---|---|
| Alert deep link | Slack / PagerDuty / ADOC alert notification | Run ID, failed node, time range |
| Pipeline listing | ADOC → Discover → Pipelines → click pipeline name | Pipeline context, latest run |
| Dataset asset page | ADOC → Discover → Assets → click dataset → View Lineage | Dataset as the lineage root |
| Global search | Search bar in global header | Entity as the lineage root |
| Run details page | ADOC → Pipeline Run Details → View Lineage | Specific run context |
| Impact analysis trigger | Node context menu → View Downstream Impact | Selected node as impact source |
| Data product page | ADOC → Data Products → Lineage tab | Data product as the lineage root |

### 8.2 Navigation Hierarchy

```
Global Header (Namespace, Domain, Tenant, Search)
│
├── Pipeline Health Command Center  [Screen 1 — Default landing page]
│
├── Lineage Explorer               [Screen 2 — Interactive lineage canvas]
│     ├── Pipeline Perspective
│     ├── Dataset Perspective
│     ├── Business Perspective
│     ├── Impact Perspective
│     └── Root-Cause Perspective
│
├── Run-Level Lineage              [Screen 3 — Execution timeline + run graph]
│
├── Impact Analysis View           [Screen 4 — Downstream impact visualization]
│
└── Root-Cause Investigation View  [Screen 5 — Upstream failure tracing]
```

---

## 9. Screen 1 — Pipeline Health Command Center

This is the landing page for lineage and pipeline monitoring. It answers the question: **"What is the state of all pipelines right now?"** before a user drills into any specific lineage.

### 9.1 Layout

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│  Global Header: [Namespace ▼] [Domain ▼] [Team ▼] [Last 24h ▼]    [Search 🔍]  │
├──────────────────────┬──────────────────────────────────────────────────────────┤
│                      │  ┌──────────┐ ┌──────────┐ ┌──────────┐ ┌────────────┐  │
│  Left Filter Panel   │  │ Total    │ │ Runs     │ │ SLA      │ │ Open       │  │
│                      │  │Pipelines │ │(24h)     │ │ Breaches │ │ Alerts     │  │
│  □ Platform          │  │  142     │ │  1,847   │ │   3      │ │   12       │  │
│  □ Domain            │  │          │ │ ✓ 1,821  │ │ ▲ P1: 1  │ │ 🔴 Crit: 4 │  │
│  □ Team / Owner      │  │          │ │ ✗  26    │ │ ▲ P2: 2  │ │ 🟠 High: 8 │  │
│  □ Status            │  └──────────┘ └──────────┘ └──────────┘ └────────────┘  │
│  □ Criticality       ├──────────────────────────────────────────────────────────┤
│  □ Tags              │  Pipeline Health Table                                    │
│                      │  ┌────────────────────────────────────────────────────┐  │
│  [Apply Filters]     │  │ Name │Status│Reliability│SLA│Alerts│LastRun│Impact│  │
│                      │  │ ── Tier 1 Pipelines ──────────────────────────────│  │
│                      │  │ cust_orders_etl │ ✗FAIL │ 94%│ ⚠️  │ 2 🔴│ 2h ago│3↓│  │
│                      │  │ inventory_sync  │ ✓OK   │ 99%│ ✓  │ 0   │15m ago│0 │  │
│                      │  │ ── Tier 2 Pipelines ──────────────────────────────│  │
│                      │  │ ...                                               │  │
│                      │  └────────────────────────────────────────────────────┘  │
│                      ├──────────────────────────────────────────────────────────┤
│                      │  Recent Failures Timeline  [Last 6h]                     │
│                      │  ████████████████░░░░░░░░░░░░░░░░░░░  [sparkline]       │
└──────────────────────┴──────────────────────────────────────────────────────────┘
```

### 9.2 Summary Cards

| Card | Content | Interaction |
|---|---|---|
| Total Pipelines | Count of all registered pipelines in the current namespace/domain | Click → Filter pipeline table to all |
| Runs (Last 24h) | Total runs, with success/failure breakdown and mini pie chart | Click Success/Failure segment → Filter table by status |
| SLA Breaches | Count of pipelines that missed their SLA in the current period, grouped by priority | Click → Filter table to SLA-breached pipelines |
| Open Alerts | Count by severity (Critical, High, Medium, Low) | Click severity → Filter table by that alert severity |

### 9.3 Pipeline Health Table

Each row represents one pipeline. Columns are ordered by priority for the Data Operations and Operations personas.

| Column | Description | Sortable | Default Sort |
|---|---|---|---|
| Pipeline Name | Name, platform icon, domain badge | Yes | By criticality tier then alphabetical |
| Status | Last run outcome: Succeeded, Failed, Running, Cancelled, Unknown | Yes | — |
| Reliability | 7-day reliability score (% successful runs), shown as percentage and sparkline | Yes | — |
| SLA | SLA compliance indicator: On Time, At Risk, Breached | Yes | — |
| Open Alerts | Count of active unresolved alerts, grouped by severity icon | Yes | — |
| Last Run | Timestamp of most recent execution with duration comparison to baseline | Yes | — |
| Downstream Impact | Count of downstream pipelines and datasets at risk if this pipeline fails | Yes | — |
| Actions | Open Lineage, View Latest Run, View Alerts | — | — |

### 9.4 Recent Failures Timeline

A horizontal timeline showing the last 6 hours of pipeline failures across the namespace, grouped by pipeline. Each failure is a clickable marker that opens the run-level lineage for that run. The timeline is colour-coded by severity and annotated with pipeline names.

### 9.5 Behaviour by Persona

| Persona | Default Sort | Default Filters | Default Time Range |
|---|---|---|---|
| Data Operations | Status Desc (Failed first) | All platforms, all domains | Last 24 hours |
| ETL Engineer | Reliability Asc (lowest first) | My team's pipelines | Last 7 days |
| Data Steward | Domain grouping | Their domain | Last 7 days |
| Data Owner | Criticality (Tier 1 first) | Their data products | Last 24 hours |
| Platform Admin | SLA Breaches first | All tenants | Last 24 hours |

---

## 10. Screen 2 — Lineage Explorer Canvas

The main interactive lineage visualization. Reached from the Command Center, search, asset pages, or alert deep links.

### 10.1 Layout

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│ Breadcrumb: Home / Lineage / customer_orders_etl                                 │
│ [Perspective ▼: Pipeline] [Run: Latest ▼] [Depth: 2 ▼] [Save View] [Share] [⋮] │
├──────────────────┬───────────────────────────────────────────────┬───────────────┤
│                  │                                               │               │
│  Filter Panel    │      Lineage Canvas (interactive graph)       │ Details Panel │
│                  │                                               │               │
│ Platform:        │  [External Source]──▶[Airflow DAG]──▶[dbt]   │ (Empty until  │
│ ☑ Airflow        │       └──────────────────────▶[Databricks]   │  node clicked)│
│ ☑ dbt            │                          ▼         ▼         │               │
│ ☑ Databricks     │               [Output Dataset A] [Dataset B]  │               │
│ ☑ Delta/S3       │                          ▼                    │               │
│                  │               [Downstream Pipeline]           │               │
│ Status:          │                                               │               │
│ ☑ Succeeded      │  ┌───────────────────────────────────┐       │               │
│ ☑ Failed         │  │ Zoom [+][-][⊡]  Layout[→][↓][⊞]  │       │               │
│ ☑ Running        │  │ Show: ☑Datasets ☑Tasks ☑Quality   │       │               │
│ ☐ Skipped        │  └───────────────────────────────────┘       │               │
│                  │                                               │               │
│ Criticality:     │                                               │               │
│ ☑ Tier 1         │                                               │               │
│ ☑ Tier 2         │                                               │               │
│ ☐ Tier 3         │                                               │               │
│                  │                                               │               │
│ Domain:          │                                               │               │
│ [Commercial ▼]   │                                               │               │
│                  │                                               │               │
│ Team:            │                                               │               │
│ [Data Eng ▼]     │                                               │               │
│                  │                                               │               │
│ Tags:            │                                               │               │
│ [+Add Tag]       │                                               │               │
│                  │                                               │               │
│ Time:            │                                               │               │
│ [Last 7 Days ▼]  │                                               │               │
│                  │                                               │               │
│ [Apply] [Reset]  │                                               │               │
│                  │                                               │               │
└──────────────────┴───────────────────────────────────────────────┴───────────────┘
```

### 10.2 Canvas Controls

| Control | Behaviour |
|---|---|
| Zoom In / Out | Mouse scroll or zoom buttons. Graph reflows on zoom to prevent overlap. |
| Reset View | Returns to the default centred view with the root node in focus. |
| Fit to Screen | Scales the entire visible graph to fit the canvas without panning. |
| Layout: Left-to-Right | Default. Data flows left to right. Source on far left, consumers on far right. |
| Layout: Top-to-Bottom | Alternative. Source at top, consumers at bottom. |
| Layout: Grouped | Groups nodes by platform or domain into visual clusters. |
| Show / Hide Datasets | Toggles dataset nodes on/off to simplify the view. |
| Show / Hide Tasks | Toggles individual task or model nodes inside pipelines. |
| Show Quality Overlay | Toggles quality score badges on all nodes. |
| Expand All | Expands all collapsed pipeline nodes to show internal tasks/models. |
| Collapse All | Collapses all expanded pipeline nodes to logical view. |
| Depth Selector | Controls how many upstream and downstream levels are visible (1–5 or All). |

### 10.3 Perspective Selector

The perspective selector changes which nodes are visible and which are highlighted, without changing the underlying lineage graph. Perspectives are described in Section 11.

### 10.4 Run Selector

| Option | Description |
|---|---|
| Latest run | Shows lineage coloured by the status of the most recent execution |
| Historical (date picker) | Shows lineage as it appeared at a specific historical time |
| Specific run ID | Opens lineage for one specific run — linked from alerts and the run details page |
| Compare two runs | Side-by-side diff of lineage graph and run performance |

---

## 11. Lineage Perspectives

Each perspective is a named mode within the Lineage Explorer that changes the focus and highlighted elements.

| Perspective | Purpose | Highlighted Nodes | Expanded by Default | Primary Persona |
|---|---|---|---|---|
| **Pipeline View** | Show upstream and downstream pipelines | All pipeline nodes, collapsed | No task-level detail | ETL Engineer |
| **Dataset View** | Centre on a dataset; show all producers and consumers | Dataset nodes, producer and consumer pipelines | No | Data Steward |
| **Execution View** | Show a specific run with status overlay | All nodes in the run, coloured by status | Yes — all spans expanded | Data Operations |
| **Impact View** | Highlight all downstream nodes affected by the selected node | Downstream nodes by criticality | No | ETL Engineer, Data Steward |
| **Root-Cause View** | Highlight all upstream nodes leading to a failure | Upstream nodes, failure path highlighted | Yes — upstream chain expanded | Data Operations |
| **Business View** | Show logical pipelines and data products only | Collapsed logical pipeline nodes, data product nodes | No — technical detail hidden | Data Owner, Product Owner |
| **Cross-Platform View** | Show all platforms side by side | All platforms, grouped by platform | No | Platform Admin |
| **Column Lineage View** | Show field-to-field transformations | Column-level nodes within datasets | Fields expanded | ETL Engineer, Data Steward |

---

## 12. Lineage Node Specification

### 12.1 Node Visual Anatomy

Every node on the canvas uses a consistent visual structure:

```
┌─────────────────────────────────────────────────────┐
│  [Platform Icon]  Node Name                    [⋮]  │
│  Entity Type          [Status Badge]                │
│  Owner: Team Name                                   │
│  Tier: 1  |  Quality: 98%  |  SLA: ✓              │
└─────────────────────────────────────────────────────┘
```

### 12.2 Node Types and Required Attributes

| Node Type | Shape | Minimum Visible Attributes | Additional Attributes on Hover |
|---|---|---|---|
| Airflow DAG | Rounded rectangle | Name, status, owner, schedule summary | Namespace, last run timestamp, task count, success rate |
| Airflow Task | Smaller rounded rectangle (inside DAG) | Name, task type icon, status | Operator, retries, start time, duration |
| dbt Job | Rounded rectangle (diamond corner accent) | Name, project, status | Environment, model count, last run |
| dbt Model | Smaller node (inside dbt job) | Name, materialization icon, status | Database, schema, execution duration |
| dbt Test | Small node linked to model | Test name, pass/fail | Affected row count, compiled SQL link |
| Databricks Workflow | Rounded rectangle (spark icon) | Name, workspace, status | Cluster type, run duration, job count |
| Databricks Task | Smaller node (inside workflow) | Name, task type, status | Compute, duration, error if failed |
| Dataset / Table | Hexagonal or cylinder shape | Name, schema, freshness, quality score | Last updated, record count, size, owner |
| External Source | Square with dashed border | System name, connection type | Owner, namespace |
| Data Product | Bold bordered rectangle | Product name, health score, SLA | Owner team, constituent datasets |
| Unknown / Unresolved | Dashed border, grey | Technical ID, discovery source | Last seen, unresolved reason |

### 12.3 Universal Node Attributes

Every node, regardless of type, must display the following:

| Attribute | Requirement |
|---|---|
| Platform Icon | Visual icon for Airflow, dbt, Databricks, Delta, S3, or external system |
| Status | Succeeded (✓), Failed (✗), Running (►), Delayed (⚠), Skipped (—), Unknown (?). Never colour alone. |
| Criticality | Tier 1 / Tier 2 / Tier 3 badge, where applicable |
| Quality Score | Percentage score from linked data quality policies, where available |
| SLA Status | On Time (✓), At Risk (⚠), Breached (✗), Not Set (—) |
| Ownership | Owning team or individual name |
| Discovery Source | OpenLineage / API / Scanner / Manual — shown in tooltip |

### 12.4 Node Colour and Status Encoding

Status is communicated using both icon, shape, and colour to meet accessibility requirements.

| Status | Icon | Shape Modifier | Colour |
|---|---|---|---|
| Succeeded | ✓ | Solid border | Green |
| Failed | ✗ | Thick red border | Red |
| Running | ► | Animated pulse border | Blue |
| Delayed / At Risk | ⚠ | Orange dashed border | Orange |
| Skipped | — | Grey fill | Grey |
| Unknown | ? | Dotted border | Light grey |

---

## 13. Edge Specification

### 13.1 Edge Types

| Edge Type | Meaning | Visual Style |
|---|---|---|
| Orchestrates | One Airflow task controls another pipeline | Solid arrow |
| Triggers | A task starts a dbt job or Databricks Workflow | Solid arrow, bold |
| Executes | A job executes a model or notebook | Dashed arrow |
| Reads | A pipeline or task consumes a dataset | Arrow from dataset to pipeline |
| Writes | A pipeline or task creates or updates a dataset | Arrow from pipeline to dataset |
| Transforms | One dataset derives from another | Arrow between datasets, curved |
| Depends On | One entity depends on another completing first | Dotted arrow |
| Column Lineage | A field in one dataset maps to a field in another | Thin line between column-level nodes |
| Unknown | A discovered relationship not yet classified | Grey dotted arrow |

### 13.2 Edge Status Overlay

When in Execution perspective, edges carry the run status of the data flow they represent:

| Edge State | Visual Modifier | Meaning |
|---|---|---|
| Successful data flow | Green edge | Data passed through this relationship in the run |
| Failed data flow | Red edge, broken animation | Data flow failed at this relationship |
| Skipped data flow | Grey edge | Upstream failure caused this edge to be skipped |
| Partial data flow | Orange edge | Partial data passed — records or quality warning |

### 13.3 Edge Detail on Click

Selecting an edge opens a small edge detail popover:

| Attribute | Description |
|---|---|
| Source | Originating entity name and type |
| Target | Destination entity name and type |
| Relationship Type | Reads, Writes, Triggers, Executes, Transforms, Depends On |
| Discovery Source | OpenLineage, Platform API, Scanner, or Manual |
| First Seen | Timestamp when this relationship was first detected |
| Last Seen | Timestamp of the most recent confirmed execution |
| Run Reference | The specific pipeline run during which this edge was observed |
| Data Volume | Records or bytes transferred in the most recent run, where available |

---

## 14. Screen 3 — Run-Level Lineage and Execution Timeline

This screen combines the lineage graph with an execution timeline to show exactly what happened during one specific pipeline run.

### 14.1 Layout

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│ Breadcrumb: Pipelines / customer_orders_etl / Run: 2026-06-18T02:00:00Z         │
│ ┌───────────────────────────────────────────────────────────────────────────┐  │
│ │ RUN HEADER                                                                │  │
│ │ Pipeline: customer_orders_etl  │  Run ID: dagrun_20260618T020000          │  │
│ │ Status: ✗ FAILED               │  Started: 02:00:12  Ended: 02:14:51      │  │
│ │ Duration: 14m 39s (▲ +3m vs baseline) │ Reliability Check: 2/3 Passed    │  │
│ │ [← Previous Run]    [Select Run ▼]    [Next Run →]    [Compare Runs]      │  │
│ └───────────────────────────────────────────────────────────────────────────┘  │
├──────────────────────────────────────────────────────────────────────────────── │
│  ┌────────────────────────────────────────────────────────────┐                │
│  │  LINEAGE GRAPH (Run-scoped)                                │  DETAILS PANEL │
│  │                                                            │  ──────────── │
│  │  [S3 Source]──►[Ingest Task ✓]──►[dbt Job ✗]              │  Node: dbt    │
│  │                        │               │                  │  stg_orders   │
│  │                        │           [stg_orders ✗]         │  Status: FAILED│
│  │                        │           [int_orders ─]         │  Duration: 5m  │
│  │                        │           [fct_orders ─]         │  Error:        │
│  │                [DB Workflow ─]                             │  Null rate on  │
│  │                [Validate   ─]                             │  order_id:     │
│  │                [Publish    ─]                             │  23% > 5%      │
│  │                        │                                  │  threshold     │
│  │                   [Output ─]                              │  ──────────── │
│  └────────────────────────────────────────────────────────────┘  [View Logs] │
│                                                                   [View SQL]  │
│  EXECUTION TIMELINE  [Expand ▲]                                   [Upstream ►]│
│  ┌────────────────────────────────────────────────────────────┐               │
│  │  02:00          02:05          02:10          02:14:51      │               │
│  │  ├──────── DAG Run ──────────────────────────────────────✗ │               │
│  │    ├────── ingest_task ──────────────────────────────────✓  │               │
│  │    ├────────── dbt_job ────────────────────────────────✗    │               │
│  │    │            ├── stg_orders ───────────────────────✗     │               │
│  │    │            ├── int_orders (SKIPPED)                     │               │
│  │    │            └── fct_orders (SKIPPED)                     │               │
│  │    └────────────────── databricks_workflow (SKIPPED)        │               │
│  └────────────────────────────────────────────────────────────┘               │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### 14.2 Run Header Specification

| Element | Requirement |
|---|---|
| Pipeline name | Clickable — opens the pipeline detail page |
| Run ID | Correlation ID that links Airflow, dbt, and Databricks runs for this execution |
| Run status | Aggregated status across all platforms in the run |
| Duration vs baseline | Comparison to the 7-day average run duration, with percentage deviation |
| Data reliability ratio | Number of quality checks passed vs total checks evaluated |
| Run navigation | Previous run and next run arrows; run selector dropdown showing last 30 runs |

### 14.3 Execution Timeline

The timeline is a Gantt-style span chart. Each row is one span (DAG run, task, dbt model, Databricks task). The horizontal axis is wall-clock time.

| Feature | Specification |
|---|---|
| Root span | Always the first row — represents the full pipeline run |
| Child spans | Indented below the root span to reflect the execution hierarchy |
| Hover on span | Shows: span name, status, start time, duration, records in/out |
| Click on span | Highlights the corresponding node in the lineage graph and opens the details panel |
| Bottleneck indicator | Spans that contribute more than 20% of total duration are marked with a flame icon |
| Concurrent execution | Parallel spans shown as overlapping bars at the same indentation level |
| Cross-platform spans | dbt run spans and Databricks run spans are visually differentiated by platform colour band |

### 14.4 Run Correlation Identifiers

| Identifier | Purpose |
|---|---|
| Correlation ID | A unique identifier that groups executions across Airflow, dbt, and Databricks into one logical run |
| Airflow DAG Run ID | Identifies the Airflow orchestration execution |
| Airflow Task Instance ID | Identifies the specific task that triggered downstream jobs |
| dbt Run ID | Identifies the dbt Cloud job execution |
| Databricks Run ID | Identifies the Databricks Workflow run |
| Dataset Version | The partition, snapshot timestamp, or write version of each dataset produced in this run |

### 14.5 Input and Output Asset Panel

Accessible as a tab below the timeline. Lists every dataset the run consumed or produced.

| Column | Description |
|---|---|
| Asset Name | Dataset, table, file, or partition name with schema path |
| Direction | Read (consumed) or Written (produced) |
| Records | Record count for this run |
| Bytes | Data volume in this run |
| Quality Score | Quality check result for this specific run's output |
| Version / Partition | The specific version or partition written or read |
| Freshness | Whether this asset was updated within its expected freshness window |

---

## 15. Screen 4 — Impact Analysis View

Answers the question: **"If this node fails or changes, what breaks downstream?"**

### 15.1 Entry Points

- Node context menu → View Downstream Impact
- Impact perspective from the perspective selector
- Alert email or Slack message: "View Impact"

### 15.2 Layout

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│ Impact Analysis: Starting from [stg_orders] — Downstream Impact                 │
│ Depth: [All ▼]  Filter by Tier: [All ▼]  Filter by Domain: [All ▼]            │
├────────────────────────────────────────────────┬────────────────────────────────┤
│  IMPACT GRAPH                                   │  IMPACT SUMMARY                │
│                                                 │                                │
│  [stg_orders] ──────────────────────────────►  │  Directly impacted:  3 nodes  │
│       │                                         │  Total downstream:  12 nodes  │
│       ▼                                         │                                │
│  [int_orders] ────────────────────────────────► │  By Criticality:              │
│       │                                         │  ● Tier 1: 2 datasets         │
│       ▼                                         │  ● Tier 2: 4 datasets         │
│  [fct_orders] ──────────────────────────────► │  ● Tier 3: 6 datasets         │
│   Tier 1 ⚠                                     │                                │
│       │                        │               │  By Team:                     │
│       ▼                        ▼               │  Analytics Platform: 5         │
│  [rpt_revenue]  ◄──  [marketing_pipeline]      │  Finance Reporting: 3          │
│   Tier 1 ⚠       Tier 2                       │  ML Platform: 4               │
│       │                                         │                                │
│       ▼                                         │  SLA at Risk:                 │
│  [BI Dashboard]                                 │  rpt_revenue — 06:00 deadline │
│                                                 │  Expected delivery in: 2h 14m │
│                                                 │                                │
│                                                 │  [Notify Owners]              │
│                                                 │  [Export Impact Report]       │
└────────────────────────────────────────────────┴────────────────────────────────┘
```

### 15.3 Impact Summary Panel Requirements

| Element | Specification |
|---|---|
| Direct impact count | Number of nodes immediately downstream of the selected node |
| Total downstream count | Full downstream count across all depth levels |
| Tier breakdown | Counts of Tier-1, Tier-2, and Tier-3 impacted nodes |
| Team breakdown | Grouped count of impacted nodes by owning team |
| SLA at risk | Any Tier-1 or Tier-2 downstream nodes whose SLA deadline falls within the expected resolution window |
| Notify owners | Button that generates a pre-populated notification to the owners of impacted nodes |
| Export impact report | Exports the impact summary as a structured CSV or PDF |

### 15.4 Node Highlighting in Impact View

| Impact Level | Visual Treatment |
|---|---|
| Directly impacted (1 hop) | Bold border, filled background in amber |
| Indirectly impacted (2+ hops) | Lighter amber border, unfilled |
| Tier-1 nodes | Red highlight regardless of hop count |
| Not impacted | Dimmed, greyed out |

---

## 16. Screen 5 — Root-Cause Investigation View

Answers the question: **"Why did this pipeline fail and what upstream condition caused it?"**

### 16.1 Entry Points

- Failed node context menu → Trace Upstream Root Cause
- Root-Cause perspective from the perspective selector
- Alert deep link when alert type is failure

### 16.2 Root-Cause Panel Specification

When the root-cause perspective is activated, the UI:

1. Automatically expands upstream lineage from the selected failing node to a configurable depth (default: 3 levels)
2. Highlights the upstream path that contains the root cause
3. Opens the root-cause details panel alongside the graph

| Panel Section | Content |
|---|---|
| Failing Node | Name, platform, status, error message summary |
| Root-Cause Candidate | The most upstream node in the failure chain that itself has a direct failure signal |
| Failure Chain | Ordered list of nodes in the failure chain from root cause to the failing node |
| Data Quality Context | Quality policy results on the root-cause node and each node in the chain |
| Freshness Context | Whether any upstream dataset had a freshness violation before the failure |
| Suggested Action | AI-assisted recommendation (where ADOC ADM is enabled) |
| Error Details | Full error log summary for each node in the failure chain |
| Related Alerts | Other active alerts that may be correlated with this failure |

### 16.3 Root-Cause Evidence Cards

Each node in the failure chain is displayed as an evidence card below the graph:

```
┌─────────────────────────────────────────────────────────┐
│ 🔴 ROOT CAUSE CANDIDATE                                 │
│ Node:    s3://raw/orders (External Source)              │
│ Signal:  Data arrived 4h 12m late (expected every 2h)  │
│ Quality: No quality policies attached                   │
│ Action:  [Check Source System] [View Asset Details]     │
└─────────────────────────────────────────────────────────┘
        │
        ▼
┌─────────────────────────────────────────────────────────┐
│ 🟠 FAILURE PROPAGATION                                  │
│ Node:    stg_orders (dbt model)                        │
│ Signal:  Null rate on order_id: 23% (threshold: 5%)    │
│ Cause:   Upstream source contained null order IDs       │
│ Action:  [View Failed Query] [View Policy Result]       │
└─────────────────────────────────────────────────────────┘
        │
        ▼
┌─────────────────────────────────────────────────────────┐
│ ⬛ BLOCKED (Skipped due to upstream failure)            │
│ Node:    fct_orders (dbt model)                        │
│ Signal:  Skipped — dependency stg_orders failed         │
└─────────────────────────────────────────────────────────┘
```

---

## 17. Column-Level Lineage

Column-level lineage traces individual fields across datasets and through transformation logic.

### 17.1 Entry Points

- Dataset node → Column Lineage tab in details panel
- Node context menu → View Column Lineage
- Column Lineage perspective from the perspective selector

### 17.2 Column Lineage Canvas

When activated, the lineage canvas zooms into the selected dataset and reveals column-level nodes within each dataset:

```
[raw.orders]              [stg_orders]         [fct_orders]
├── order_id ──────────► ├── order_id ──────► ├── order_id
├── customer_id ─────────► ├── customer_id ───► ├── customer_id
├── amount ─────────────► ├── amount       ─► ├── order_total (SUM)
├── created_at ──────────► ├── order_date      ├── order_date
└── status               └── ...               └── ...
```

### 17.3 Column-Level Node Attributes

| Attribute | Description |
|---|---|
| Column name | The field name within the dataset |
| Data type | Declared or inferred type |
| Transformation | SQL expression or function applied (e.g. SUM, CAST, COALESCE) |
| Sensitivity label | PII, Confidential, Internal, or Public, where catalogued |
| Quality indicator | Whether this column has active quality checks |
| Lineage source | Whether this lineage is from OpenLineage parsing, SQL parsing, or manual annotation |

### 17.4 Column-Level Search

Users can search for a specific column name from the global search bar. The result opens the dataset in column lineage view, with the matching column highlighted and its full upstream and downstream trace rendered.

---

## 18. Data Quality Integration in Lineage

Data quality is not a separate view. It is embedded into the lineage graph so that every node tells the user whether the data flowing through it can be trusted.

### 18.1 Quality Score Overlay

When the quality overlay is enabled (toggle in canvas controls):

- Every dataset node displays a quality score badge (e.g. 98.4%)
- Every pipeline node displays the data reliability score from executed policies
- Nodes with no quality policies display an "Unmonitored" indicator

### 18.2 Quality Signals by Node Type

| Node Type | Quality Signal Displayed |
|---|---|
| Dataset node | Overall quality score (% of checks passed), freshness status |
| dbt Model node | dbt test pass/fail count; row count; compiled SQL link for failures |
| Airflow Task node | Records in vs records out; any data quality automation result |
| Databricks Task node | Records processed; reconciliation result if configured |

### 18.3 Hard-Linked vs Soft-Linked Policies

| Policy Type | Behaviour in Lineage |
|---|---|
| Hard-Linked | Policy was executed as part of this specific pipeline run. Quality score reflects this run's data. |
| Soft-Linked | Policy has its own schedule. Quality score reflects the most recent execution after this run. Shown with a "~" indicator to signal approximate scope. |

### 18.4 Policy Results in the Details Panel

When a dataset or pipeline node is selected, the details panel includes a Policies tab showing:

- Policy name and type (Data Quality, Reconciliation, Schema Drift, Data Drift)
- Last execution status and timestamp
- Pass/fail ratio
- Affected row count (for failed checks)
- Link to the full policy execution report

---

## 19. Node and Edge Interactions

### 19.1 Node Interactions

| Interaction | Expected Behaviour |
|---|---|
| Hover | Tooltip shows: status, owner, last run timestamp, input count, output count, quality score |
| Single click | Opens the details panel for the selected node |
| Double click | Opens the full asset or pipeline detail page in a new tab |
| Right-click / Context menu | Presents contextual actions listed below |
| Expand (pipeline node) | Reveals internal tasks, models, or notebooks within the pipeline node |
| Collapse (expanded pipeline) | Returns the pipeline to its logical view |
| Focus | Re-centres the graph on the selected node and resets visible depth relative to it |
| Pin | Keeps this node visible even when the depth filter excludes it |

### 19.2 Node Context Menu Actions

| Action | Available On | Behaviour |
|---|---|---|
| View Details | All nodes | Opens or updates the details panel |
| Trace Upstream | Any node | Switches to Root-Cause perspective, expands upstream |
| View Downstream Impact | Any node | Switches to Impact perspective, shows downstream |
| View Column Lineage | Dataset nodes | Switches to Column Lineage perspective |
| Open in Source Platform | Pipeline and task nodes | Opens the entity directly in Airflow, dbt Cloud, or Databricks UI |
| Open in Data Catalog | Dataset nodes | Opens the asset in the connected data catalog |
| View All Runs | Pipeline nodes | Opens the run history for the pipeline |
| View Alerts | Any node with active alerts | Opens alert list scoped to this node |
| Share Node View | All nodes | Copies a deep link to this node's lineage view |

### 19.3 Restricted Nodes

When a user encounters a node they are not authorised to view:

- The node is rendered as a masked boundary node with a lock icon
- The node name is replaced with: "Restricted Entity"
- Edges to and from the restricted node are shown, but the node's metadata is hidden
- A tooltip explains: "You do not have access to view this asset"
- Restricted nodes do not expose any metadata in the frontend payload

---

## 20. Large Graph Handling

| Scenario | UI Behaviour |
|---|---|
| More than 50 nodes | Clusters of related nodes grouped by domain or platform; each cluster is expandable |
| More than 200 edges | Related edges bundled into single thick arrows with a count badge |
| Deep lineage (5+ levels) | Additional levels loaded progressively on user request ("Load 2 more levels") |
| High-degree node (20+ connections) | Only immediate connections shown; a badge shows remaining connections; click to reveal |
| Circular dependency | Cycle highlighted in red; a "View Cycle" button opens a focused cycle-only subgraph |
| Cross-domain lineage | Nodes grouped by domain with visual domain separators |
| Cross-platform lineage | Nodes grouped by platform with platform header bands |
| Repeated micro-pipeline steps | Collapsed into a single logical pipeline node by default |

The backend must support server-side lineage filtering and progressive loading. The frontend must not wait for the full graph to load before rendering the initial visible portion.

---

## 21. Search and Navigation

### 21.1 Global Search

Accessible from the global header on all screens. Search is tenant-aware and returns only entities the current user is authorised to view.

| Search Capability | Specification |
|---|---|
| Entity search | Pipeline, DAG, task, job, model, workflow, dataset, table, column, tag, owner |
| Auto-suggestion | Dropdown shows up to 10 matching results grouped by entity type |
| Fuzzy matching | Partial name matches surface results |
| Column search | Searching a column name returns the parent dataset and highlights the column |
| Owner search | Searching a team or person name returns all pipelines and datasets owned by them |
| Tag search | Searching a tag returns all tagged entities |
| Recent searches | Last 5 searches displayed in the search dropdown |

### 21.2 Navigation Behaviour

| Behaviour | Specification |
|---|---|
| Breadcrumb | Every screen shows environment, domain, platform, and entity in a breadcrumb trail |
| Deep link | Every lineage view, selected node, run, and perspective has a stable, shareable URL |
| Context preservation | Filters, depth, run selection, and time range are preserved when navigating between nodes |
| Back navigation | Browser back button returns to the previous graph state without losing context |
| Source navigation | Opens the selected entity in its native platform (Airflow, dbt Cloud, Databricks) |

---

## 22. Empty and Error States

| Scenario | UI Behaviour |
|---|---|
| No lineage found for entity | Show: "No lineage has been discovered for this entity. Discovery status: Pending / Not configured." Provide action to view integration status. |
| Partial lineage — upstream missing | Show known downstream lineage; mark upstream boundary with a dashed node labelled "Unknown upstream" |
| Partial lineage — downstream missing | Show known upstream lineage; mark downstream boundary with a dashed node labelled "Consumers not yet discovered" |
| Unauthorised entity in path | Render a masked boundary node with a lock icon; do not expose any metadata |
| Integration unavailable | Show last-known lineage with a banner: "Lineage data from [Platform] is stale. Last synced: [timestamp]." |
| Missing run correlation | When runs cannot be correlated across platforms, show Airflow and dbt/Databricks runs as separate nodes with a "Correlation unavailable" tooltip |
| Missing dataset metadata | Show dataset with a warning badge; display technical identifier only |
| Lineage loading failure | Keep the current graph; show a retry option; do not blank the screen |
| Stale lineage | Banner with last refresh timestamp and a "Refresh Now" action |
| Empty pipeline table | Show empty state with instructions: "No pipelines registered yet. Connect your first platform to get started." |

---

## 23. Organizational Metadata

All nodes and relationships in the lineage graph carry organizational metadata that is used for filtering, access control, and ownership resolution.

| Metadata Group | Attributes | Source |
|---|---|---|
| Tenant | Tenant ID, Tenant Name | Deployment configuration |
| Organization | Division, Department, Business Unit | IAM groups, Metadata Registry |
| Geography | Region, Country, Legal Entity | Deployment configuration |
| Domain | Business Domain, Data Domain, Subdomain | Tags, Catalog, Metadata Registry |
| Product | Product Name, Application, Data Product | Manual annotation, Catalog |
| Team | Owning Team, Operating Team, Support Team | IAM groups, Pipeline metadata |
| Ownership | Technical Owner, Data Owner, Data Steward | Catalog, Pipeline metadata |
| Namespace | Workspace, Catalog, Schema, Bucket, DAG Namespace | Platform API, OpenLineage |
| Tags | System-generated and user-defined | Pipeline metadata, Catalog, Scanner |
| Criticality | Tier 1, Tier 2, Tier 3 | Manual assignment, Catalog |

---

## 24. Filtering Requirements

All filters apply tenant-aware and RBAC-aware scoping before presenting options.

| Filter | Available Values | Multi-select |
|---|---|---|
| Platform | Airflow, dbt, Databricks, Delta/S3, External | Yes |
| Entity Type | DAG, Task, Job, Model, Workflow, Dataset, External | Yes |
| Domain | Authorised business domains | Yes |
| Team | Authorised teams in scope | Yes |
| Owner | Technical Owner, Data Owner, Data Steward | Yes |
| Status | Succeeded, Failed, Running, Delayed, Skipped, Unknown | Yes |
| Criticality | Tier 1, Tier 2, Tier 3 | Yes |
| SLA Status | On Time, At Risk, Breached, Not Set | Yes |
| Tags | System and custom tags | Yes |
| Time Range | Last 1h, 6h, 24h, 7 days, 30 days, Custom, Specific Run | Single |
| Lineage Depth | 1, 2, 3, 4, 5, All | Single |
| Quality Score | Any, Below 95%, Below 80%, Unmonitored | Single |
| Alert Severity | Critical, High, Medium, Low, None | Yes |

Filter state must be persisted in the page URL so that shared links and bookmarks preserve the selected filters.

---

## 25. Tenancy and Access Control

| Requirement | Specification |
|---|---|
| Tenant isolation | Users see only entities belonging to authorised tenants; enforced at the API layer |
| Backend enforcement | Tenant and RBAC filtering occurs before data is returned to the UI; no client-side filtering |
| Domain isolation | Access may be restricted by domain, team, workspace, or namespace |
| Node authorisation | Each pipeline and dataset node supports individual authorisation |
| Edge authorisation | Relationships must not expose the metadata of unauthorised source or target entities |
| Masked boundary | Unauthorised entities are shown as locked boundary nodes with no metadata |
| Cross-tenant access | Disabled by default; requires explicit administrative enablement |
| Shared links | Shared URLs reapply the receiving user's permissions; no metadata leaks through shared links |
| Export control | Exports contain only entities the exporting user is authorised to view |
| Audit logging | All searches, node views, exports, and restricted-asset access attempts are recorded |
| Column sensitivity | PII or confidential columns are masked or hidden based on the user's data access role |

---

## 26. Logs, Events, and Metrics Panel

Operational context is available from the selected lineage node in the details panel without replacing the lineage graph. The panel slides in from the right and occupies approximately 30% of the canvas width.

### 26.1 Details Panel Tabs

| Tab | Content |
|---|---|
| Overview | Name, platform, entity type, owner, domain, tags, criticality, SLA, discovery source, last updated |
| Run Status | Current status, duration, start time, end time, comparison to baseline |
| Inputs / Outputs | List of datasets read and written in this run with record counts and versions |
| Logs | Error summary from the most recent failed run; link to full logs in the source platform |
| Events | Chronological list: start, complete, retry, failed, SLA breach, schema change events |
| Policies | Linked data quality policies, their last execution status, and reliability score |
| Metrics | Records read/written, bytes, duration trend, success rate trend (sparklines) |
| Alerts | Open alerts scoped to this node, grouped by severity |
| Lineage Summary | Upstream count, downstream count, impacted dataset count, linked pipeline count |

### 26.2 Operational Metrics Specification

| Metric Category | Metrics |
|---|---|
| Execution metrics | Duration (current and 7-day trend), queue time, retry count, task/model success rate |
| Data metrics | Records read, records written, bytes read, bytes written |
| Freshness metrics | Last update timestamp, expected update frequency, freshness delay |
| Reliability metrics | 7-day reliability score, 30-day SLA attainment, mean time to recovery |
| Quality metrics | Quality score (latest and 7-day trend), policy pass rate, test failure count |
| Lineage metrics | Upstream node count, downstream node count, impacted dataset count |

The UI must render summarised logs for the most recent failure. A deep link to the source platform (Airflow, dbt Cloud, Databricks, CloudWatch) is always provided for full log access.

---

## 27. Micro-Frontend Architecture

| Micro-Frontend | Responsibility | Renders On |
|---|---|---|
| Pipeline Health Command Center | Summary cards, pipeline table, failure timeline | Screen 1 |
| Lineage Canvas | Graph rendering, expansion, collapse, zoom, focus, layout | All lineage screens |
| Filter Panel | Metadata, platform, status, domain, time, depth filtering | All screens |
| Perspective Selector | Perspective switching and state management | Screen 2 |
| Run Selector | Run history, run picker, run comparison | Screen 2, 3 |
| Execution Timeline | Span Gantt chart with bottleneck indicators | Screen 3 |
| Node Details Panel | Overview, run status, inputs/outputs, logs, events, policies, metrics | All screens |
| Impact Analysis Panel | Downstream impact graph and summary | Screen 4 |
| Root-Cause Panel | Upstream failure chain and evidence cards | Screen 5 |
| Column Lineage Canvas | Field-to-field graph overlay | Screen 2 (column mode) |
| Search | Global entity search with autosuggest | Global header |
| Saved Views | Save and load persona-specific configurations | Global header |
| Access Boundary Handler | Masked node rendering and restricted-access UX | All screens |
| Share and Export | Deep link generation and lineage export | All screens |

### 27.1 Configuration Hierarchy

```
Global Defaults
    │
    ▼
Tenant-Level Config
    │
    ▼
Domain-Level Config
    │
    ▼
Persona-Level Config (set by admin, based on user role)
    │
    ▼
Individual User Preferences (saved by the user)
```

### 27.2 Configurable Elements per Persona

| Configuration Item | ETL Engineer | Data Operations | Data Steward | Data Owner | Platform Admin |
|---|---|---|---|---|---|
| Default perspective | Pipeline | Execution / Root-Cause | Dataset | Business | Cross-Platform |
| Default lineage depth | 3 | 2 | 3 | 1 (collapsed) | All |
| Task-level detail | Expanded | Expanded | Collapsed | Hidden | Expanded |
| Quality overlay | On | On | On | On (score only) | On |
| SLA indicator | On | On | On | On | On |
| Column lineage access | Yes | No | Yes | No | Yes |
| Export allowed | Yes | Yes | Yes (domain only) | No | Yes (all) |
| Graph layout | Left-to-right | Left-to-right | Left-to-right | Collapsed | Grouped |

---

## 28. Non-Functional UX Requirements

| Area | Requirement |
|---|---|
| **Performance** | The pipeline health summary cards must load within 2 seconds. Lineage graph initial render (up to 50 nodes) must complete within 3 seconds. Additional nodes load progressively without blocking the initial view. |
| **Scalability** | The backend must support server-side filtering, clustering, and progressive loading for graphs with more than 500 nodes. The frontend renders clusters, not raw node lists, at this scale. |
| **Accessibility** | WCAG 2.1 AA compliance. Status, criticality, and severity must never be communicated by colour alone — always paired with icon or text label. |
| **Responsiveness** | Desktop (1440px and above) is the primary target. Large tablet (1024px) must be supported with a simplified layout. Mobile is out of scope. |
| **Consistency** | Node and relationship definitions must be consistent across all perspectives and across all platforms. A dbt model node in Pipeline view must look and behave the same as in Column Lineage view. |
| **Traceability** | Every node and edge must display its discovery source (OpenLineage, API, Scanner, Manual). |
| **Security** | Unauthorised metadata must never reach the browser. All filtering and access control is enforced at the API layer, not in the UI. |
| **Observability** | Monitor API latency, graph render time, error rates, timeout rates, and incomplete lineage response rates. Alert the platform team if graph load time exceeds 5 seconds. |
| **Availability** | When a source platform integration is unavailable, the last-known lineage is displayed with a staleness banner. The system does not show a blank canvas. |
| **Deep Links** | Every screen, perspective, run, and selected node must have a stable, bookmarkable, shareable URL. Links must reapply RBAC on load. |

---

## 29. Lineage Relationship Reference

| Source Entity | Relationship | Target Entity | Edge Label |
|---|---|---|---|
| Airflow DAG | Contains | Airflow Task | Contains |
| Airflow Task | Triggers | dbt Job | Triggers |
| Airflow Task | Triggers | Databricks Workflow | Triggers |
| Airflow Task | Reads | Dataset | Reads |
| Airflow Task | Writes | Dataset | Writes |
| dbt Job | Executes | dbt Model | Executes |
| dbt Model | Reads | Dataset | Reads |
| dbt Model | Writes | Dataset | Writes |
| dbt Model | Depends On | dbt Model | Depends On |
| dbt Test | Validates | dbt Model | Validates |
| Databricks Workflow | Contains | Databricks Task | Contains |
| Databricks Task | Reads | Dataset | Reads |
| Databricks Task | Writes | Dataset | Writes |
| Dataset | Transformed Into | Dataset | Transforms |
| Pipeline | Depends On | Pipeline | Depends On |
| Pipeline Run | Consumes | Dataset Version | Consumes |
| Pipeline Run | Produces | Dataset Version | Produces |
| Column | Derived From | Column | Derives From |
| Column | Joined With | Column | Joined With |
| Column | Aggregated Into | Column | Aggregated Into |

---

## 30. Acceptance Criteria

Acceptance criteria are organised by user persona goal to reflect a goal-oriented approach.

### Goal 1: A Data Operations Engineer can detect and trace a failure from alert to root cause without leaving the platform

| ID | Criterion |
|---|---|
| LIN-OPS-01 | An alert deep link opens the run-level lineage of the specific failed run with the failing node pre-selected and its error summary visible without any additional navigation |
| LIN-OPS-02 | From the failing node, the engineer can trace the upstream failure chain in one click using the Root-Cause perspective |
| LIN-OPS-03 | The execution timeline shows every span across Airflow, dbt, and Databricks in the same view, correlated by a single run |
| LIN-OPS-04 | Skipped nodes are shown and distinguishable from failed nodes |
| LIN-OPS-05 | From the root-cause view, the engineer can see the blast radius: count of downstream impacted datasets by criticality tier |
| LIN-OPS-06 | A shareable deep link to the current lineage view can be generated in one click and respects the recipient's RBAC on load |

### Goal 2: An ETL Engineer can complete a pre-change impact analysis before deploying

| ID | Criterion |
|---|---|
| LIN-ENG-01 | An engineer can search for any dbt model, Airflow DAG, or Databricks Workflow and open its lineage within 2 interactions |
| LIN-ENG-02 | The lineage graph shows all downstream dependents of a selected node across all platforms |
| LIN-ENG-03 | Each downstream node displays its quality score and SLA status alongside its name |
| LIN-ENG-04 | Column-level lineage is accessible from any dataset node and shows field-to-field transformation paths |
| LIN-ENG-05 | The impact analysis view lists the total downstream node count, Tier-1 nodes at risk, and owning teams |

### Goal 3: A Data Steward can audit a dataset's full producer and consumer chain

| ID | Criterion |
|---|---|
| LIN-STW-01 | Opening a dataset from the catalog launches the Dataset perspective with the dataset centred and producers and consumers visible |
| LIN-STW-02 | Each producer pipeline node shows the last run status, owner, and data quality score |
| LIN-STW-03 | Freshness status is visible on every dataset node without opening the details panel |
| LIN-STW-04 | All active quality policies and their last-run results are visible in the node details panel |
| LIN-STW-05 | A lineage view can be exported as a PDF containing only entities the steward is authorised to see |

### Goal 4: A Data Owner can review data product health without technical knowledge

| ID | Criterion |
|---|---|
| LIN-OWN-01 | The Business perspective shows a collapsed logical lineage where technical details are hidden and the view is labelled with business domain terms |
| LIN-OWN-02 | Each logical pipeline node shows: name, health score, SLA status, and owner team |
| LIN-OWN-03 | A Data Owner can understand the full lineage of their data product without needing to expand any technical nodes |
| LIN-OWN-04 | SLA breach or at-risk indicators are visible at the data product level |

### Goal 5: A Platform Administrator can identify lineage coverage gaps

| ID | Criterion |
|---|---|
| LIN-ADM-01 | The Cross-Platform perspective shows lineage across all tenants and platforms the admin is authorised to view |
| LIN-ADM-02 | Unresolved or orphaned nodes are visibly marked and filterable |
| LIN-ADM-03 | Integration health (last sync time per platform) is visible from the lineage interface |
| LIN-ADM-04 | Nodes with no quality policies attached are marked as "Unmonitored" and are filterable |

### Goal 6: Cross-platform run correlation is accurate and visible

| ID | Criterion |
|---|---|
| LIN-COR-01 | An Airflow DAG run and the dbt run and Databricks run it triggers are shown as a single correlated execution under a single root span |
| LIN-COR-02 | The correlation ID is visible in the run header and in each correlated span |
| LIN-COR-03 | When correlation is unavailable, the runs are shown as separate nodes with a "Correlation unavailable" indicator — not merged silently |

### Goal 7: Access control is correctly enforced

| ID | Criterion |
|---|---|
| LIN-SEC-01 | A user cannot see any node, edge, or metadata belonging to a tenant they are not authorised for — enforced at the API layer |
| LIN-SEC-02 | Restricted nodes in an otherwise accessible graph are shown as masked boundary nodes — not removed silently |
| LIN-SEC-03 | A shared deep link reapplies the receiving user's RBAC on load — a user with fewer permissions sees a different (reduced) view of the same link |
| LIN-SEC-04 | Exports contain only entities the exporting user is authorised to view |
| LIN-SEC-05 | All node access events, export events, and restricted-asset view attempts are recorded in the audit log |

---

*Document status: Draft v2.0 — For review and iteration.*  
*Maintained in: IDAF Platform Documentation — Confluence / GitHub Wiki.*  
*Owner: Platform Product & Architecture Chapter.*

# End-to-End Pipeline Lineage Monitoring — UX Specification

**Document Version:** 2.2
**Status:** Draft for Review
**Platform:** IDAF Data Observability — Powered by Acceldata ADOC
**Stack:** Apache Airflow · dbt Cloud · Databricks Workflows · AWS · Delta Lake

---

## Table of Contents

1. [Design Philosophy](#1-design-philosophy)
2. [Scope](#2-scope)
3. [Supported Platforms and Entities](#3-supported-platforms-and-entities)
4. [Lineage Conceptual Model](#4-lineage-conceptual-model)
5. [Static (Logical) vs Dynamic (Runtime) Views](#5-static-logical-vs-dynamic-runtime-views)
6. [Entry Points — Dashboard and Alert](#6-entry-points--dashboard-and-alert)
7. [User Journey Maps](#7-user-journey-maps)
8. [Interaction: Pipeline Health Dashboard](#8-interaction-pipeline-health-dashboard)
9. [Interaction: Lineage Explorer](#9-interaction-lineage-explorer)
10. [Lineage Perspectives](#10-lineage-perspectives)
11. [Interaction: Run-Level Lineage and Execution Timeline (Dynamic View)](#11-interaction-run-level-lineage-and-execution-timeline-dynamic-view)
12. [Interaction: Impact Analysis](#12-interaction-impact-analysis)
13. [Interaction: Root-Cause Investigation](#13-interaction-root-cause-investigation)
14. [Interaction: Column-Level Lineage](#14-interaction-column-level-lineage)
15. [Node Specification](#15-node-specification)
16. [Edge Specification](#16-edge-specification)
17. [Data Quality Integration](#17-data-quality-integration)
18. [Node and Edge Interaction Behaviours](#18-node-and-edge-interaction-behaviours)
19. [Large Graph Handling](#19-large-graph-handling)
20. [Search and Navigation](#20-search-and-navigation)
21. [Empty and Error States](#21-empty-and-error-states)
22. [Organizational Metadata and Filtering](#22-organizational-metadata-and-filtering)
23. [Tenancy and Access Control](#23-tenancy-and-access-control)
24. [Logs, Events, and Metrics Panel](#24-logs-events-and-metrics-panel)
25. [Non-Functional Requirements](#25-non-functional-requirements)
26. [Acceptance Criteria](#26-acceptance-criteria)

---

## 1. Design Philosophy

| Principle | Statement |
|---|---|
| **Two Views, One Graph** | Every lineage graph has two modes — Static (what is designed) and Dynamic (what actually ran). Users move between them without re-navigating. |
| **Dashboard Before Canvas** | A user must be able to scope and select what they want to see before entering the lineage canvas. The dashboard is the gateway, not a separate product. |
| **Alert is an Entry Point** | Lineage must be reachable directly from an alert with the failing run, node, and error already loaded. |
| **Monitoring Before Exploration** | The system must first tell the user whether something is healthy or broken, then let them explore why. |
| **Shortest Path to Insight** | An engineer investigating a failure must reach root cause within the fewest interactions possible. |
| **Context Without Switching** | Status, ownership, quality, and SLA must be visible on the lineage canvas without opening another tool. |
| **Progressive Disclosure** | Show summary information first; reveal technical depth on demand. |
| **Accessibility** | Status, severity, and relationship type must never be communicated by colour alone. |

---

## 2. Scope

| In Scope | Out of Scope |
|---|---|
| Dashboard-level lineage selection by dataset or pipeline | Pipeline scheduling and configuration |
| Alert-driven lineage entry with pre-loaded run context | Data quality rule authoring |
| Static (logical) lineage — structural, design-time view | Infrastructure administration |
| Dynamic (runtime) lineage — execution-scoped, status-overlaid view | Complete log management |
| E2E pipeline-to-pipeline and pipeline-to-data lineage | Business rule management |
| Dataset-to-dataset lineage | Data classification authoring |
| Run-level lineage and execution timeline | Environment comparison (sandbox vs production) |
| Impact analysis — downstream of a failure or change | |
| Root-cause investigation — upstream from a failure | |
| Column-level field-to-field lineage | |
| Data quality overlay on lineage nodes | |
| SLA and criticality tracking on all nodes | |
| Cross-platform run correlation (Airflow ↔ dbt ↔ Databricks) | |
| Tenant-isolated, RBAC-enforced lineage | |
| Export and shareable deep links | |

---

## 3. Supported Platforms and Entities

| Platform | Supported Entities | Integration Method |
|---|---|---|
| Apache Airflow | DAG, DAG Run, Task, Task Instance | OpenLineage, ADOC SDK |
| dbt Cloud | Project, Job, Run, Model, Test, Source | dbt Cloud API connector |
| Databricks | Workspace, Workflow, Job, Run, Task, Notebook | OpenLineage, Databricks API |
| Delta Lake / AWS S3 | Catalog, Schema, Table, View, File, Partition | Unity Catalog, Scanner |
| External Sources | JDBC, S3, API endpoint, SaaS system | Manual registration, Scanner |

> Airflow is always the orchestration root. When Airflow triggers a dbt job or Databricks Workflow, the Airflow DAG run is the root of the cross-platform run correlation tree.

---

## 4. Lineage Conceptual Model

### 4.1 Full Cross-Platform Lineage Graph

The complete lineage model is a directed graph connecting all platforms. This is the single source of truth from which both Static and Dynamic views are derived.

<div style="font-family:sans-serif;font-size:13px;max-width:580px;padding:8px;">

  <div style="text-align:center;margin-bottom:4px;">
    <div style="display:inline-block;background:#dbeafe;border:2px solid #2563eb;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      External Source &nbsp;/&nbsp; Raw Storage (S3) &nbsp;/&nbsp; JDBC System<br>
      <small style="font-weight:400;font-size:11px;color:#1e40af;">Raw events · reference tables · third-party feeds · files · streams</small>
    </div>
  </div>

  <div style="text-align:center;color:#6b7280;font-size:18px;line-height:26px;">↓ <small style="font-size:11px;font-style:italic;">ingested and landed into raw storage</small></div>

  <div style="text-align:center;margin-bottom:4px;">
    <div style="display:inline-block;background:#fef3c7;border:2px solid #d97706;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      Airflow DAG &nbsp;→&nbsp; Airflow Tasks<br>
      <small style="font-weight:400;font-size:11px;color:#92400e;">Orchestration Layer — schedules and sequences all downstream jobs; monitors run status; retries on failure; sends completion signals</small>
    </div>
  </div>

  <div style="display:flex;justify-content:space-around;color:#6b7280;font-size:12px;line-height:28px;">
    <span>↙ triggers dbt job on task completion</span>
    <span>triggers Databricks Workflow on task completion ↘</span>
  </div>

  <div style="display:flex;gap:12px;justify-content:center;margin-bottom:4px;">
    <div style="background:#dcfce7;border:2px solid #16a34a;border-radius:6px;padding:10px 14px;font-weight:700;text-align:left;flex:1;">
      dbt Cloud Job<br>
      Staging Model → Intermediate Model → Aggregated Model<br>
      <small style="font-weight:400;font-size:11px;color:#166534;">Transformation Layer — SQL-based cleaning, joining, enrichment, and aggregation; runs dbt tests after each model; writes versioned output</small>
    </div>
    <div style="background:#fee2e2;border:2px solid #dc2626;border-radius:6px;padding:10px 14px;font-weight:700;text-align:left;flex:1;">
      Databricks Workflow<br>
      Task: Validate → Task: Enrich → Task: Publish<br>
      <small style="font-weight:400;font-size:11px;color:#991b1b;">Processing Layer — Spark-based validation, complex enrichment, reconciliation, and controlled publishing to the output layer</small>
    </div>
  </div>

  <div style="display:flex;justify-content:space-around;color:#6b7280;font-size:12px;line-height:28px;">
    <span>↘ writes curated records to output dataset</span>
    <span>writes validated records to output dataset ↙</span>
  </div>

  <div style="text-align:center;margin-bottom:4px;">
    <div style="display:inline-block;background:#f3e8ff;border:2px solid #7c3aed;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      Curated Output Dataset (Delta Table — Gold Layer)<br>
      <small style="font-weight:400;font-size:11px;color:#6d28d9;">Storage Layer — quality-checked, SLA-bound, partitioned, catalogued in Unity Catalog; serves as the authoritative data product for downstream consumers</small>
    </div>
  </div>

  <div style="text-align:center;color:#6b7280;font-size:18px;line-height:26px;">↓ <small style="font-size:11px;font-style:italic;">read by downstream consumers via Unity Catalog or API</small></div>

  <div style="text-align:center;">
    <div style="display:inline-block;background:#f3f4f6;border:2px solid #6b7280;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      Downstream Pipelines &nbsp;/&nbsp; BI Reporting Tools &nbsp;/&nbsp; ML Models &nbsp;/&nbsp; External APIs<br>
      <small style="font-weight:400;font-size:11px;color:#374151;">Consumption Layer — reports, dashboards, model training, scoring pipelines, and downstream data products built on the curated output</small>
    </div>
  </div>

</div>

### 4.2 Persona-Specific Lineage Representations

The same graph is rendered with different levels of detail depending on the user's role and selection context. These are not separate graphs — they are filtered presentations of the same model.

---

**Pipeline-Centric (ETL / Operations) — Input → Process → Output**

Used when a pipeline is the entry point. Every processing step in the chain is visible and inspectable.

<div style="font-family:sans-serif;font-size:12px;padding:8px;overflow-x:auto;">
  <table style="border-collapse:collapse;">
    <tr>
      <td rowspan="2" style="padding:0 6px 0 0;vertical-align:middle;">
        <div style="background:#dbeafe;border:2px solid #2563eb;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;margin-bottom:6px;">
          Input Dataset A<br>
          <small style="font-weight:400;color:#1e40af;font-size:10px;">Raw source events or transactions</small>
        </div>
        <div style="background:#dbeafe;border:2px solid #2563eb;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
          Input Dataset B<br>
          <small style="font-weight:400;color:#1e40af;font-size:10px;">Reference or lookup data (dimensions)</small>
        </div>
      </td>
      <td rowspan="2" style="text-align:center;color:#6b7280;font-size:20px;padding:0 6px;vertical-align:middle;">→</td>
      <td rowspan="2" style="padding:0 6px;vertical-align:middle;">
        <div style="background:#fef3c7;border:2px solid #d97706;border-radius:5px;padding:10px 12px;font-weight:700;text-align:left;">
          Airflow DAG<br>
          Task: Ingest<br>
          <small style="font-weight:400;color:#92400e;font-size:10px;">Lands raw data into storage; triggers dbt job and Databricks Workflow; monitors completion and retries on failure</small>
        </div>
      </td>
      <td style="color:#6b7280;font-size:13px;padding:0 6px;vertical-align:bottom;padding-bottom:10px;">→</td>
      <td style="padding:0 6px 10px 0;vertical-align:bottom;">
        <div style="background:#dcfce7;border:2px solid #16a34a;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
          dbt Cloud Job<br>
          Staging Model → Intermediate Model → Aggregated Model<br>
          <small style="font-weight:400;color:#166534;font-size:10px;">SQL transformations — clean and type-cast in Staging; join and enrich in Intermediate; aggregate and finalise in Aggregated</small>
        </div>
      </td>
      <td style="text-align:center;color:#6b7280;font-size:20px;padding:0 6px;vertical-align:middle;">→</td>
      <td rowspan="2" style="padding:0 0 0 6px;vertical-align:middle;">
        <div style="background:#f3e8ff;border:2px solid #7c3aed;border-radius:5px;padding:10px 12px;font-weight:700;text-align:left;">
          Curated Output Table<br>
          (Gold Layer — Delta)<br>
          <small style="font-weight:400;color:#6d28d9;font-size:10px;">Quality-checked; SLA-bound; catalogued in Unity Catalog; served to all downstream consumers</small>
        </div>
      </td>
    </tr>
    <tr>
      <td style="color:#6b7280;font-size:13px;padding:0 6px;vertical-align:top;padding-top:10px;">→</td>
      <td style="padding:10px 6px 0 0;vertical-align:top;">
        <div style="background:#fee2e2;border:2px solid #dc2626;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
          Databricks Workflow<br>
          Task: Validate → Task: Enrich → Task: Publish<br>
          <small style="font-weight:400;color:#991b1b;font-size:10px;">Spark-based validation of record counts and data quality; complex enrichment; controlled publishing to the Delta output layer</small>
        </div>
      </td>
      <td style="text-align:center;color:#6b7280;font-size:20px;padding:0 6px;vertical-align:middle;">→</td>
    </tr>
  </table>
</div>

---

**Dataset-Centric (Governance / Stewardship) — Dataset to Dataset**

Used when a dataset is the entry point. The orchestration machinery collapses into a labelled transformation edge. Only datasets and their relationships are primary nodes.

<div style="font-family:sans-serif;font-size:12px;padding:8px;overflow-x:auto;">
  <div style="display:flex;align-items:center;gap:8px;flex-wrap:nowrap;">
    <div style="display:flex;flex-direction:column;gap:6px;">
      <div style="background:#dbeafe;border:2px solid #2563eb;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
        Source Dataset A<br>
        <small style="font-weight:400;color:#1e40af;font-size:10px;">Raw events or transactions</small>
      </div>
      <div style="background:#dbeafe;border:2px solid #2563eb;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
        Source Dataset B<br>
        <small style="font-weight:400;color:#1e40af;font-size:10px;">Reference or dimension data</small>
      </div>
    </div>
    <div style="text-align:center;color:#6b7280;font-size:18px;line-height:1.4;">
      →<br>
      <small style="font-size:9px;color:#9ca3af;display:block;white-space:nowrap;font-style:italic;">Entity ETL Pipeline</small>
      <small style="font-size:9px;color:#9ca3af;display:block;white-space:nowrap;font-style:italic;">(pipeline abstracted as edge)</small>
    </div>
    <div style="background:#f3e8ff;border:2px solid #7c3aed;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
      Intermediate Dataset<br>
      <small style="font-weight:400;color:#6d28d9;font-size:10px;">Enriched · joined · cleaned</small>
    </div>
    <div style="text-align:center;color:#6b7280;font-size:18px;line-height:1.4;">
      →<br>
      <small style="font-size:9px;color:#9ca3af;display:block;white-space:nowrap;font-style:italic;">Entity ETL Pipeline</small>
      <small style="font-size:9px;color:#9ca3af;display:block;white-space:nowrap;font-style:italic;">(pipeline abstracted as edge)</small>
    </div>
    <div style="background:#f3e8ff;border:2px solid #7c3aed;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
      Curated Output Dataset<br>
      <small style="font-weight:400;color:#6d28d9;font-size:10px;">Gold layer · SLA-bound · quality-checked · catalogued</small>
    </div>
    <div style="color:#6b7280;font-size:18px;">→</div>
    <div style="display:flex;flex-direction:column;gap:6px;">
      <div style="background:#f3f4f6;border:2px solid #6b7280;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
        Downstream Reporting Dataset<br>
        <small style="font-weight:400;color:#374151;font-size:10px;">BI reports · dashboards</small>
      </div>
      <div style="background:#f3f4f6;border:2px solid #6b7280;border-radius:5px;padding:8px 12px;font-weight:700;text-align:left;">
        ML Feature Dataset<br>
        <small style="font-weight:400;color:#374151;font-size:10px;">Model training · scoring</small>
      </div>
    </div>
  </div>
</div>

> Clicking a transformation edge in the dataset-centric view reveals the pipeline name, owner, and last run status — without expanding into tasks.

---

**Business (Logical) — Data Product View**

Used by data owners. Logical pipeline names and data product names only. No task-level detail unless explicitly expanded.

<div style="font-family:sans-serif;font-size:13px;max-width:460px;padding:8px;">

  <div style="text-align:center;margin-bottom:4px;">
    <div style="display:inline-block;background:#dbeafe;border:2px solid #2563eb;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      Source System<br>
      <small style="font-weight:400;font-size:11px;color:#1e40af;">CRM · ERP · Transactional Database · Event Stream</small>
    </div>
  </div>

  <div style="text-align:center;color:#6b7280;font-size:18px;line-height:26px;">↓ <small style="font-size:11px;font-style:italic;">raw data flows into the platform</small></div>

  <div style="background:#fef3c7;border:2px solid #d97706;border-radius:6px;padding:10px 16px;font-weight:700;text-align:left;margin-bottom:4px;">
    Entity ETL Pipeline<br>
    <small style="font-weight:400;font-size:11px;color:#92400e;">Logical Pipeline &nbsp;|&nbsp; Health: 94% &nbsp;|&nbsp; SLA: ⚠ At Risk &nbsp;|&nbsp; Owner: Data Engineering<br>Ingests, transforms, and publishes data to the curated data product</small>
  </div>

  <div style="text-align:center;color:#6b7280;font-size:18px;line-height:26px;">↓ <small style="font-size:11px;font-style:italic;">writes curated, governed records</small></div>

  <div style="text-align:center;margin-bottom:4px;">
    <div style="display:inline-block;background:#fce7f3;border:2px solid #db2777;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      Curated Data Product<br>
      <small style="font-weight:400;font-size:11px;color:#9d174d;">SLA-bound · catalogued · governed · quality-assured<br>Authoritative dataset served to business consumers</small>
    </div>
  </div>

  <div style="text-align:center;color:#6b7280;font-size:18px;line-height:26px;">↓ <small style="font-size:11px;font-style:italic;">consumed by business applications</small></div>

  <div style="text-align:center;">
    <div style="display:inline-block;background:#f3f4f6;border:2px solid #6b7280;border-radius:6px;padding:10px 20px;font-weight:700;text-align:left;">
      Consuming Application<br>
      <small style="font-weight:400;font-size:11px;color:#374151;">BI Dashboard · Reporting Tool · External API · ML Pipeline</small>
    </div>
  </div>

</div>

---

## 5. Static (Logical) vs Dynamic (Runtime) Views

Every lineage graph in the system operates in one of two fundamental modes. These are toggled without re-navigating — the user switches between them on the same canvas.

### 5.1 Static (Logical) View

The Static view represents the **designed topology** of the pipeline — the structural blueprint as configured, independent of any specific execution.

| Characteristic | Detail |
|---|---|
| **What it shows** | Nodes, relationships, ownership, domain metadata, quality policies (not results), SLA definitions, and data dependencies as they are configured |
| **What does not change** | The graph topology remains stable unless the pipeline structure itself changes |
| **Primary use** | Understanding architecture, pre-change impact analysis, governance reviews, data stewardship audits, onboarding |
| **Entry points** | Dataset selection from dashboard, pipeline selection from dashboard, global search |
| **Quality signals shown** | Policy definitions and coverage (e.g. "3 policies attached") — not run-specific results |
| **Status shown** | Configured SLA, criticality tier, ownership — not run status |
| **Run context** | None — the graph reflects the current configured state |

The Static view is the **correct starting point** for any planning or governance activity. It answers: *"What is this pipeline supposed to do, and what does it connect to?"*

---

### 5.2 Dynamic (Runtime) View

The Dynamic view overlays **actual execution data** on the same graph. It shows what happened during a specific run (or the latest run).

| Characteristic | Detail |
|---|---|
| **What it shows** | Run status on every node and edge, execution timeline (Gantt), records in/out, duration vs baseline, quality policy results, SLA attainment |
| **What changes** | The status overlay and metrics change with every run selection |
| **Primary use** | Incident response, root-cause analysis, SLA monitoring, run validation after deployment |
| **Entry points** | Alert deep link (pre-loaded with the failing run), "Latest Run" from the health dashboard, specific run selection in the run selector |
| **Quality signals shown** | Policy execution results scoped to the selected run (pass/fail counts, affected rows) |
| **Status shown** | Succeeded / Failed / Running / Skipped / Cancelled per node and edge — overlaid on the Static topology |
| **Run context** | Always scoped to a specific run or latest run |

The Dynamic view answers: *"What happened in this execution, and where did it go wrong?"*

---

### 5.3 Switching Between Views

| Control | Behaviour |
|---|---|
| **Static / Logical toggle** | Shows the structural graph with no run status overlay. Quality badges show policy coverage, not results. |
| **Dynamic / Runtime toggle** | Activates the run selector. Graph is overlaid with the selected run's status. Execution timeline is shown. |
| **Run selector** | Available only in Dynamic mode. Options: Latest Run, specific run from history, or Compare Two Runs. |
| **State preservation** | Switching between views preserves the selected root node, depth, and filter state. Only the data overlay changes. |
| **URL encoding** | The view mode (static or dynamic) and selected run are encoded in the URL so that shared links preserve the context. |

---

## 6. Entry Points — Dashboard and Alert

There are two primary ways to enter the lineage system. Each carries a different intent and pre-loads a different context into the Lineage Explorer.

### 6.1 Dashboard Entry — Selection-Driven Lineage

The dashboard is the **planning and monitoring gateway**. A user selects what they want to see — either a dataset or a pipeline — using org metadata and filter criteria before entering the canvas. The lineage opens in **Static view by default**, because dashboard-driven exploration is typically structural and analytical.

#### Entry Path A — Dataset-Centric Selection

The user selects one or more datasets as the subject of the lineage. The Lineage Explorer opens in the **Dataset perspective**, showing what datasets are used to build the selected dataset and what downstream datasets it feeds.

**Selection filters available:**

| Filter | Values |
|---|---|
| Domain / Subdomain | Business or data domain |
| Owning Team | Team responsible for the dataset |
| Criticality | Tier 1 · Tier 2 · Tier 3 |
| Data Product | Datasets belonging to a named data product |
| Schema / Catalog | Unity Catalog path |
| Tags | System or user-defined tags |
| Freshness Status | On Time · Stale · Not Monitored |
| Quality Score | Any · Below 95% · Below 80% · Unmonitored |

**What loads:** Lineage Explorer opens with the selected dataset centred, Dataset perspective active, Static view on, dataset-to-dataset relationships rendered.

---

#### Entry Path B — Pipeline-Centric Selection

The user selects one or more pipelines as the subject of the lineage. The Lineage Explorer opens in the **Pipeline perspective**, showing the full Input → Process → Output chain for the selected pipeline.

**Selection filters available:**

| Filter | Values |
|---|---|
| Platform | Airflow · dbt · Databricks |
| Domain / Subdomain | Business or data domain |
| Owning Team | Team responsible for the pipeline |
| Criticality | Tier 1 · Tier 2 · Tier 3 |
| Status (Latest Run) | Succeeded · Failed · Running · Unknown |
| SLA Status | On Time · At Risk · Breached · Not Set |
| Tags | System or user-defined tags |
| Namespace | DAG namespace, Databricks workspace, dbt project |
| Alert Severity | Critical · High · Medium · Low · None |

**What loads:** Lineage Explorer opens with the selected pipeline centred, Pipeline perspective active, Static view on, full execution chain rendered.

---

#### Switching from Static to Dynamic on the Dashboard

Once the user is in the Lineage Explorer (reached from the dashboard), they can switch to the Dynamic (Runtime) view using the Static/Dynamic toggle. This activates the run selector and overlays the latest run's status on the same graph they were exploring. The transition is immediate and does not require re-navigation.

---

### 6.2 Alert Entry — Run-Scoped Lineage

An alert fires (via ADOC, Slack, PagerDuty, or email). The alert notification contains a deep link that opens the lineage system **directly in Dynamic view**, pre-loaded with the specific failing run.

**Context pre-loaded on alert entry:**

| Element | Source |
|---|---|
| Pipeline identity | Alert payload |
| Run ID (failing run) | Alert payload — cross-platform correlation ID |
| Failing node | Pre-selected; details panel open with error summary |
| Execution timeline | Rendered and scrolled to the failing span |
| Run status overlay | Active on all nodes and edges |
| Quality policy result | Loaded for the failing node if a policy triggered the alert |

**View on alert entry:** Dynamic (Runtime) view is active. The user can toggle to Static view at any time to see the structural context of the failure without the run overlay.

**Alert types that support lineage deep links:**

| Alert Type | Lineage Context Loaded |
|---|---|
| Pipeline failure | Failing pipeline run, failing node pre-selected |
| SLA breach | The pipeline whose SLA was breached, latest run loaded |
| Data quality failure | The dataset whose quality check failed, policy result in details panel |
| Schema change detected | The affected dataset, upstream producer pipeline in view |
| Freshness violation | The stale dataset, producer pipeline in view |

---

## 7. User Journey Maps

The following journeys represent the primary end-to-end flows a user takes from entry to goal completion. Each journey identifies the entry point, the sequence of interactions, and the end state.

---

### Journey 1 — Dashboard: Dataset Selection to Lineage Exploration

**Goal:** Understand what datasets feed into a target dataset and what consumes it — for governance or pre-change assessment.

<div style="font-family:sans-serif;font-size:11px;padding:10px;background:#f9fafb;border-radius:8px;border:1px solid #e5e7eb;margin-bottom:14px;overflow-x:auto;">
  <div style="display:flex;align-items:center;gap:4px;white-space:nowrap;">
    <div style="background:#dbeafe;border:1.5px solid #2563eb;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">①&nbsp;Open Dashboard<br><span style="font-weight:400;">Apply Filters</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#dcfce7;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">②&nbsp;Select Dataset<br><span style="font-weight:400;">Aggregated Output Table</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">③&nbsp;Explore Static<br><span style="font-weight:400;">Graph</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">④&nbsp;Hover Node<br><span style="font-weight:400;">Tooltip</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fef3c7;border:1.5px solid #d97706;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑤&nbsp;Switch to<br><span style="font-weight:400;">Dynamic View</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fee2e2;border:1.5px solid #dc2626;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑥&nbsp;Select Failed<br><span style="font-weight:400;">Run</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fee2e2;border:1.5px solid #dc2626;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑦&nbsp;Click Failing<br><span style="font-weight:400;">Node</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f0fdf4;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑧&nbsp;Share<br><span style="font-weight:400;">Deep Link</span></div>
  </div>
</div>

| Step | User Action | System Response | State After Step |
|---|---|---|---|
| 1 | Opens Pipeline Health Dashboard; applies filters — Domain, Criticality: Tier 1, Quality Score: Below 95% | Dashboard dataset table narrows to matching datasets | Filtered dataset list visible |
| 2 | Selects dataset: Curated Output Dataset | Lineage Explorer opens — Static (Logical) View, Dataset perspective active; Aggregated Output Table centred; source datasets with transformation edges on left; downstream consumers on right | Static graph loaded; each node shows freshness, quality score, owner, SLA |
| 3 | Clicks a transformation edge (left side) | Popover shows: pipeline name, owner team, last run status — no task-level expansion | Dataset-centric view maintained |
| 4 | Hovers over downstream node: Downstream Reporting Dataset | Tooltip: Tier 1 · SLA: daily by 06:00 · Quality: 97.1% | Contextual metadata visible without navigation |
| 5 | Toggles Static → Dynamic | Run selector activates; latest run pre-selected; run status overlaid on all nodes and edges; execution timeline appears | Aggregated Output Table shows SUCCEEDED; Dynamic view active |
| 6 | Opens run selector; selects a failed run from 3 days ago | Aggregated Output Table turns red (FAILED); upstream transformation edge turns red; failing node auto-selected | Run-specific status overlaid on graph |
| 7 | Clicks the failing node | Details panel opens with error summary scoped to the selected run | Root cause evidence visible in panel without tool switching |
| 8 | Copies shareable deep link | Deep link generated encoding: Dynamic view, failed run ID, failing node, Dataset perspective | Link shared; recipient sees an access-controlled version |

---

### Journey 2 — Dashboard: Pipeline Selection to Lineage Exploration

**Goal:** Understand the full end-to-end execution chain of a pipeline — from input data through all processing steps to output datasets.

<div style="font-family:sans-serif;font-size:11px;padding:10px;background:#f9fafb;border-radius:8px;border:1px solid #e5e7eb;margin-bottom:14px;overflow-x:auto;">
  <div style="display:flex;align-items:center;gap:4px;white-space:nowrap;">
    <div style="background:#dbeafe;border:1.5px solid #2563eb;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">①&nbsp;Open Dashboard<br><span style="font-weight:400;">Apply Filters</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fef3c7;border:1.5px solid #d97706;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">②&nbsp;Select Pipeline<br><span style="font-weight:400;">Entity ETL Pipeline</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">③&nbsp;Click dbt<br><span style="font-weight:400;">Job Node</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">④&nbsp;Click Output<br><span style="font-weight:400;">Dataset Node</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑤&nbsp;Expand Databricks<br><span style="font-weight:400;">Workflow</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fef3c7;border:1.5px solid #d97706;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑥&nbsp;View Downstream<br><span style="font-weight:400;">Impact</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#dcfce7;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑦&nbsp;Switch to<br><span style="font-weight:400;">Dynamic View</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f0fdf4;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑧&nbsp;Return to<br><span style="font-weight:400;">Dashboard</span></div>
  </div>
</div>

| Step | User Action | System Response | State After Step |
|---|---|---|---|
| 1 | Opens Pipeline Health Dashboard; applies filters — Platform: Airflow, Domain, Status: Failed, Criticality: Tier 1 | Dashboard pipeline table narrows to matching pipelines | Filtered pipeline list visible |
| 2 | Selects pipeline: Entity ETL Pipeline | Lineage Explorer opens — Static (Logical) View, Pipeline perspective active; Entity ETL Pipeline centred; input datasets on left; full processing chain in centre; output datasets on right; all tasks expanded | Full Input → Process → Output chain visible |
| 3 | Clicks the dbt Job node | Details panel opens: model count, owner, domain, 3 quality policies attached | Structural metadata shown (Static view) |
| 4 | Clicks Curated Output Dataset | Details panel shows: SLA definition, criticality tier, data steward | Static node context visible |
| 5 | Expands the Databricks Workflow node | Individual Databricks tasks rendered within the workflow node | Task-level detail visible on demand |
| 6 | Right-clicks Aggregated Output Table → View Downstream Impact | Impact perspective activates; downstream nodes rendered: Downstream Reporting Dataset (Tier 1), ML Feature Dataset (Tier 2), 3 further datasets; SLA at risk: Downstream Reporting Dataset — deadline in 2h 14m | Impact summary panel shows tier breakdown and owning teams |
| 7 | Toggles Static → Dynamic | Latest run status overlaid: all nodes SUCCEEDED; duration 12m 04s vs baseline 11m 30s — within normal range | Latest run confirmed healthy; no action needed |
| 8 | Returns to dashboard | Lineage Explorer closed; dashboard state restored | Complete |

---

### Journey 3 — Alert Entry: Failure to Root Cause

**Goal:** Identify root cause of a pipeline failure and assess downstream impact — without leaving the platform.

<div style="font-family:sans-serif;font-size:11px;padding:10px;background:#f9fafb;border-radius:8px;border:1px solid #e5e7eb;margin-bottom:14px;overflow-x:auto;">
  <div style="display:flex;align-items:center;gap:4px;white-space:nowrap;">
    <div style="background:#fee2e2;border:1.5px solid #dc2626;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">①&nbsp;Alert Fires<br><span style="font-weight:400;">Click Deep Link</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fee2e2;border:1.5px solid #dc2626;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">②&nbsp;Dynamic View<br><span style="font-weight:400;">Pre-loaded</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fee2e2;border:1.5px solid #dc2626;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">③&nbsp;Review<br><span style="font-weight:400;">Details Panel</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fef3c7;border:1.5px solid #d97706;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">④&nbsp;Trace Upstream<br><span style="font-weight:400;">Root Cause</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fef3c7;border:1.5px solid #d97706;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑤&nbsp;View Downstream<br><span style="font-weight:400;">Impact</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#dbeafe;border:1.5px solid #2563eb;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑥&nbsp;Share<br><span style="font-weight:400;">Deep Link</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#dbeafe;border:1.5px solid #2563eb;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑦&nbsp;Export<br><span style="font-weight:400;">Impact CSV</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f0fdf4;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑧&nbsp;Validate<br><span style="font-weight:400;">Re-run</span></div>
  </div>
</div>

| Step | User Action | System Response | State After Step |
|---|---|---|---|
| 1 | Receives alert: "Entity ETL Pipeline — FAILED — P1 — SLA: Breached" — clicks the deep link in the alert notification | Lineage Explorer opens — Dynamic (Runtime) View; failing run pre-selected; failing node (dbt Staging Model) pre-selected and highlighted; details panel open with error summary | Error loaded: "Null rate on primary_key_column: 23% exceeded threshold of 5%" |
| 2 | Reviews the details panel | Records read: 1.2M · Records written: 0 · Duration: 3m 41s · Quality policy result: FAILED | Full error context visible without switching tools |
| 3 | Clicks "View Full Logs" in the panel | dbt Cloud opens in a new tab showing the compiled SQL for the failing model | Full execution log in source platform |
| 4 | Clicks "Trace Upstream" (context menu on failing node) | Root-Cause perspective activates; upstream chain expanded 3 levels; evidence cards rendered below the graph | Card 1 — Root Cause: Raw Source Storage (S3) arrived 4h 12m late, contained null values in the key column; Card 2 — Propagation: Staging Model null rate exceeded; Card 3 — Blocked: Intermediate Model and Aggregated Output Table skipped |
| 5 | Clicks "View Downstream Impact" | Impact perspective activates; 3 downstream pipelines, 2 Tier-1 datasets, 1 BI connection highlighted; SLA breached: Downstream Reporting Dataset — deadline passed | Impact summary panel shows owning team: Analytics Platform |
| 6 | Copies shareable deep link | Deep link generated encoding: Dynamic view, failing run ID, Root-Cause perspective, failing node | Link pasted in incident channel; recipient sees an access-controlled version |
| 7 | Exports impact summary | CSV downloaded: impacted datasets, owning teams, SLA status — scoped to authorised entities | Incident ticket updated with structured evidence |
| 8 | After remediation: opens the same deep link; selects re-run from run selector | Re-run status overlaid: all nodes SUCCEEDED; duration back to baseline; SLA breach indicator resolved | Incident closed and validated within the platform |

---

### Journey 4 — Pre-Change Impact Analysis (Pipeline-Centric)

**Goal:** Validate that a planned change to a dbt model does not break downstream consumers before deploying.

<div style="font-family:sans-serif;font-size:11px;padding:10px;background:#f9fafb;border-radius:8px;border:1px solid #e5e7eb;margin-bottom:14px;overflow-x:auto;">
  <div style="display:flex;align-items:center;gap:4px;white-space:nowrap;">
    <div style="background:#dbeafe;border:1.5px solid #2563eb;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">①&nbsp;Search<br><span style="font-weight:400;">Aggregated Output Table</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#dcfce7;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">②&nbsp;Open Static<br><span style="font-weight:400;">Pipeline View</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">③&nbsp;Set Depth<br><span style="font-weight:400;">All Downstream</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">④&nbsp;Open Column<br><span style="font-weight:400;">Lineage</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f0fdf4;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑤&nbsp;Flag Owner<br><span style="font-weight:400;">Deploy Safely</span></div>
  </div>
</div>

| Step | User Action | System Response | State After Step |
|---|---|---|---|
| 1 | Types the target model or dataset name in global search | Autocomplete shows the matching entity: model type, catalog path, and owning team | Matching entity returned |
| 2 | Selects the result | Lineage Explorer opens — Static (Logical) View, Pipeline perspective; Aggregated Output Table centred; upstream: Staging Model → Intermediate Model → Aggregated Output Table; downstream: 4 datasets, 2 pipelines, 1 BI connection | Full structural chain visible |
| 3 | Sets depth to "All Downstream" | Full downstream tree rendered; Tier-1 node highlighted: Downstream Reporting Dataset; SLA: expected by 06:00 daily | Complete blast radius visible in Static view |
| 4 | Opens Column Lineage on Aggregated Output Table (context menu) | Column Lineage perspective activates; columns expanded within Aggregated Output Table; derived_output_column traced upstream: source.raw_event_column → SUM in Intermediate Model → Aggregated Output Table.derived_output_column; downstream: Downstream Reporting Dataset.aggregated_metric_column | Field-level dependency confirmed |
| 5 | Notes the dependency and contacts the Downstream Reporting Dataset owner before deploying | — | Dependency flagged; deployment proceeds safely with owner consent |

---

### Journey 5 — Dataset Audit (Dataset-Centric, Governance)

**Goal:** Audit the full producer and consumer lineage of a critical dataset for a governance review.

<div style="font-family:sans-serif;font-size:11px;padding:10px;background:#f9fafb;border-radius:8px;border:1px solid #e5e7eb;margin-bottom:14px;overflow-x:auto;">
  <div style="display:flex;align-items:center;gap:4px;white-space:nowrap;">
    <div style="background:#dbeafe;border:1.5px solid #2563eb;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">①&nbsp;Open Dataset<br><span style="font-weight:400;">in Catalog</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">②&nbsp;Static Dataset<br><span style="font-weight:400;">View Opens</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f3e8ff;border:1.5px solid #7c3aed;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">③&nbsp;Click<br><span style="font-weight:400;">Dataset Node</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#fef3c7;border:1.5px solid #d97706;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">④&nbsp;Switch to<br><span style="font-weight:400;">Dynamic View</span></div>
    <span style="color:#6b7280;font-size:14px;">→</span>
    <div style="background:#f0fdf4;border:1.5px solid #16a34a;border-radius:5px;padding:6px 8px;font-weight:700;text-align:center;">⑤&nbsp;Export PDF<br><span style="font-weight:400;">Governance Doc</span></div>
  </div>
</div>

| Step | User Action | System Response | State After Step |
|---|---|---|---|
| 1 | Opens the Curated Output Dataset in the data catalog; clicks "View Lineage" | Lineage Explorer opens — Static (Logical) View, Dataset perspective; Curated Output Dataset centred; transformation edges from source datasets on left; consumers on right: Downstream Reporting Dataset, ML Feature Dataset, BI Dashboard | Dataset-to-dataset view loaded; no task-level detail |
| 2 | Clicks a transformation edge (left side) | Popover shows: Pipeline — Entity ETL Pipeline · Owner: Data Engineering · Last run: SUCCEEDED 45m ago | Pipeline context surfaced without perspective change |
| 3 | Clicks Aggregated Output Table node | Details panel opens: Owner: Data Engineering · Steward: Data Steward · Freshness: updated 45m ago, expected every 2h, On Time · Quality: 98.4% · 3 policies active — all passing · 1 warning: row count variance | Full governance context visible in a single panel |
| 4 | Toggles Static → Dynamic; opens run selector; selects a run from last Tuesday | Graph updates: Staging Model FAILED · Aggregated Output Table FAILED; quality result: Null rate on primary_key_column exceeded threshold | Historical incident confirmed within the lineage timeline |
| 5 | Toggles back to Static view; clicks Export | Lineage exported as PDF — dataset-to-dataset view, scoped to user's authorised domain only | Governance documentation complete |

---

## 8. Interaction: Pipeline Health Dashboard

The dashboard is the landing page for all lineage activity. Its primary role is to let users **scope and select** — either a dataset or a pipeline — before entering the Lineage Explorer. It also surfaces active failures and SLA breaches so that monitoring intent is served before any exploration begins.

### 8.1 Summary Cards (Always Visible)

| Card | Shows | Click Behaviour |
|---|---|---|
| Total Pipelines | Count of registered pipelines in scope | Resets table filters to show all |
| Runs (Last 24h) | Total runs with success/failure breakdown | Click segment → filters table to that status |
| SLA Breaches | Pipelines that missed SLA, grouped by priority | Click → filters to SLA-breached pipelines |
| Open Alerts | Count by severity: Critical · High · Medium · Low | Click severity → filters to that alert severity |

---

### 8.2 Two-Tab Selection Panel

The dashboard presents two tabs for lineage selection: **By Pipeline** and **By Dataset**. Both tabs share a common filter bar (org metadata and contextual filters). The selection made in either tab determines the root entity and perspective that opens in the Lineage Explorer.

#### Tab A — By Pipeline

A sortable, filterable table of pipelines. Selecting a pipeline opens the Lineage Explorer in Pipeline perspective, Static view.

| Column | Description |
|---|---|
| Pipeline Name | Name with platform icon and domain badge |
| Status | Last run outcome: Succeeded / Failed / Running / Unknown |
| Reliability | 7-day success rate (%) with mini sparkline |
| SLA | On Time / At Risk / Breached / Not Set |
| Open Alerts | Count by severity icon |
| Last Run | Timestamp and duration deviation from baseline |
| Downstream Impact | Count of downstream pipelines and datasets |
| Actions | Open Lineage · View Latest Run · View Alerts |

Grouping: by Criticality Tier by default (Tier 1 first). Each group is collapsible.

#### Tab B — By Dataset

A filterable list of datasets. Selecting a dataset opens the Lineage Explorer in Dataset perspective, Static view.

| Column | Description |
|---|---|
| Dataset Name | Name with catalog path and domain badge |
| Freshness | Last updated and freshness status (On Time / Stale / Not Monitored) |
| Quality Score | % of checks passed, with 7-day trend sparkline |
| Owner | Owning team and data steward |
| Criticality | Tier 1 / Tier 2 / Tier 3 |
| SLA | SLA status if one is configured |
| Producers | Count of upstream pipelines writing to this dataset |
| Consumers | Count of downstream pipelines or tools reading from this dataset |
| Actions | View Lineage · View Quality Detail |

---

### 8.3 Shared Filter Bar (Both Tabs)

The filter bar applies to whichever tab is active. Filters are composable and persist across tab switches within the same session.

| Filter Group | Filters |
|---|---|
| Org Metadata | Domain · Subdomain · Business Unit · Team · Owner · Tags |
| Platform (pipeline tab) | Airflow · dbt · Databricks · External |
| Criticality | Tier 1 · Tier 2 · Tier 3 |
| Status (pipeline tab) | Succeeded · Failed · Running · Unknown |
| SLA Status | On Time · At Risk · Breached · Not Set |
| Freshness (dataset tab) | On Time · Stale · Not Monitored |
| Quality (dataset tab) | Any · Below 95% · Below 80% · Unmonitored |
| Alert Severity | Critical · High · Medium · Low · None |
| Time Range | Last 1h · 6h · 24h · 7d · 30d · Custom |

---

### 8.4 Recent Failures Timeline (Bottom of Dashboard)

A horizontal timeline for the last 6 hours showing pipeline failures across the namespace. Each failure marker is clickable and opens the Lineage Explorer in Dynamic view, with the failing run pre-selected and the failing node highlighted. This is the **inline alert entry path** for users who are already on the dashboard.

---

## 9. Interaction: Lineage Explorer

The Lineage Explorer is the central interactive canvas. It is reached from the dashboard (dataset or pipeline selection), from global search, from asset pages, or from alert deep links.

### 9.1 Canvas State on Load

On entry, within 3 seconds:
- The root entity (pipeline, dataset, or run) is centred in the canvas
- The correct perspective is activated based on entry path (Pipeline for pipeline selection, Dataset for dataset selection, Execution for alert entry)
- The correct view mode is active: **Static** for dashboard entry, **Dynamic** for alert entry
- If entered from an alert, the failing node is pre-selected and the details panel is open
- Filter state from the dashboard is carried into the canvas

---

### 9.2 Static / Dynamic Toggle

A persistent, always-visible toggle in the canvas toolbar. It switches the data layer on the same graph without reloading or re-centering.

| State | What Changes |
|---|---|
| Switching to Static | Run status overlay removed · quality badges show policy coverage · execution timeline hidden · topology and ownership visible |
| Switching to Dynamic | Run selector activates · run status overlaid on all nodes and edges · execution timeline shown · quality badges show run-specific results |

---

### 9.3 Perspective Selector

A persistent control that changes which nodes are highlighted and which are expanded, without reloading the page. Perspectives are described in Section 10. Switching perspective does not reset filter state or selected run.

### 9.4 Depth Control

A stepper (1 · 2 · 3 · 4 · 5 · All) controlling how many hops upstream and downstream are rendered. Changing depth applies immediately. Nodes beyond depth are replaced with cluster placeholders showing the hidden node count.

### 9.5 Run Selector (Dynamic Mode Only)

| Option | Behaviour |
|---|---|
| Latest | Overlays the most recent run's status on all nodes and edges |
| Specific Run | Fetches and overlays a selected historical run |
| Compare Two Runs | Split view: run A on left, run B on right; status differences highlighted |

### 9.6 Canvas Toggles

| Toggle | Effect |
|---|---|
| Show / Hide Dataset Nodes | Removes or shows dataset nodes; edges between pipelines become direct |
| Show / Hide Task-Level Nodes | Collapses pipeline internals to a logical node or expands to tasks/models |
| Quality Overlay | Adds quality badge to all nodes (policy coverage in Static; run results in Dynamic) |
| SLA Overlay | Adds SLA status indicator to all nodes |
| Critical Path Highlight (Dynamic only) | Highlights the longest execution path in the selected run |

### 9.7 Graph Layout

Three layout modes, toggled without reloading:

| Layout | Use Case |
|---|---|
| Left-to-Right (default) | Source on far left, consumers on far right — standard data-flow direction |
| Top-to-Bottom | Source at top; better for deep pipelines |
| Grouped by Domain or Platform | Nodes clustered with visual separators; useful for cross-domain or cross-platform graphs |

### 9.8 Save, Share, and Export

| Action | Behaviour |
|---|---|
| Save View | Saves perspective, filters, depth, layout, and view mode as a named view; optionally shared to a team |
| Share | Generates a deep link encoding perspective, filters, depth, selected node, run, and view mode; re-applies recipient's RBAC on load |
| Export | Exports the visible lineage graph and node metadata as PDF or structured CSV; scoped to entities the exporting user is authorised to view |

---

## 10. Lineage Perspectives

| Perspective | Purpose | View Mode | Default Depth | Nodes Highlighted |
|---|---|---|---|---|
| **Pipeline** | Full Input → Process → Output chain | Static or Dynamic | 3 | All pipeline and dataset nodes; tasks expanded |
| **Dataset** | Dataset-to-dataset relationships; pipelines as transformation edges | Static or Dynamic | 3 | Dataset nodes primary; pipelines collapsed to edges |
| **Execution** | Run-scoped with status overlay on every node and edge | Dynamic only | All (run scope) | All run participants coloured by status |
| **Impact** | Downstream of a selected node; criticality-coloured | Static or Dynamic | All downstream | Downstream nodes by tier; non-impacted dimmed |
| **Root-Cause** | Upstream from a failing node; failure chain highlighted | Dynamic only | 3 upstream | Failure chain highlighted; non-chain nodes dimmed |
| **Business** | Logical pipelines and data products; no task-level detail | Static preferred | 2 | Collapsed logical pipeline and data product nodes |
| **Cross-Platform** | All platforms grouped and visible | Static or Dynamic | 2 | Platform-grouped clusters |
| **Column Lineage** | Field-to-field transformation graph | Static or Dynamic | Dataset-scoped | Column-level nodes expanded inside dataset nodes |

---

## 11. Interaction: Run-Level Lineage and Execution Timeline (Dynamic View)

This interaction is activated when the user enters from an alert deep link, selects a specific run from the run selector, or clicks a failure marker in the dashboard timeline. It is always in **Dynamic view**.

### 11.1 Run Header (Always Visible)

| Element | Content |
|---|---|
| Pipeline Name | Clickable — opens pipeline detail page |
| Run ID | Cross-platform correlation ID tying Airflow, dbt, and Databricks runs together |
| Aggregated Status | Succeeded / Failed / Running / Cancelled across all platforms |
| Duration | Actual vs 7-day baseline (e.g. 14m 39s · ▲ +3m vs avg) |
| Data Reliability Ratio | Quality checks passed vs total evaluated (e.g. 2/3 passed) |
| Run Navigation | ← Previous Run · Select Run ▼ · Next Run → · Compare Runs |

### 11.2 Lineage Graph (Run-Scoped)

- The same canvas as the Lineage Explorer, with run status overlaid on every node and edge
- Execution perspective is active by default
- Skipped nodes are visually distinct from failed nodes
- Clicking a node opens the details panel scoped to this run (records in/out, duration, error message)

### 11.3 Execution Timeline

A Gantt-style span chart rendered alongside the lineage graph. Each row is one span.

| Element | Behaviour |
|---|---|
| Root span | First row — full pipeline run wall-clock time |
| Child spans | Indented by hierarchy; Airflow tasks, dbt models, Databricks tasks each at their level |
| Concurrent spans | Parallel tasks shown as overlapping bars at the same indentation level |
| Cross-platform spans | dbt and Databricks spans differentiated by platform colour band |
| Bottleneck indicator | Spans contributing more than 20% of total run duration marked with a flame icon |
| Click on span | Selects the corresponding node in the lineage graph; opens details panel |
| Hover on span | Name · status · start time · duration · records in/out |

### 11.4 Run Correlation Identifiers

| Identifier | Purpose |
|---|---|
| Correlation ID | Groups executions across Airflow, dbt, and Databricks into one logical run |
| Airflow DAG Run ID | Root orchestration execution |
| dbt Run ID | The dbt Cloud job execution triggered by Airflow |
| Databricks Run ID | The Databricks Workflow run triggered by Airflow |
| Dataset Version / Partition | The specific version or partition produced or consumed in this run |

When correlation cannot be established, the runs are shown as separate nodes with a "Correlation unavailable" indicator — not silently merged.

### 11.5 Input / Output Asset Panel

A tab below the timeline listing every dataset the run consumed or produced:

| Column | Description |
|---|---|
| Asset Name | Dataset name with schema path |
| Direction | Read (consumed) or Written (produced) |
| Records | Record count for this run |
| Bytes | Data volume |
| Quality Score | Check result scoped to this run's output |
| Version / Partition | Specific partition or write version |
| Freshness | Whether updated within expected freshness window |

---

## 12. Interaction: Impact Analysis

**Entry:** Node context menu → View Downstream Impact · Impact perspective · Alert notification "View Impact" link.

Starting from a selected node, this interaction renders all downstream nodes coloured by criticality and distance.

| Node State | Visual |
|---|---|
| Directly impacted (1 hop) | Fully highlighted — amber fill |
| Indirectly impacted (2+ hops) | Amber border, no fill |
| Tier-1 nodes anywhere downstream | Red highlight regardless of hop distance |
| Not in downstream path | Dimmed / greyed out |

**Impact Summary Panel** (alongside the graph, not replacing it):

| Element | Content |
|---|---|
| Direct impact count | Nodes immediately downstream |
| Total downstream count | Full downstream count across all depth levels |
| Tier breakdown | Tier-1 / Tier-2 / Tier-3 counts |
| By owning team | Impacted node count per team |
| SLA at risk | Downstream Tier-1 or Tier-2 nodes whose SLA falls within the expected resolution window |
| Notify owners | Generates a pre-populated notification to owners of impacted Tier-1 and Tier-2 nodes |
| Export impact report | Structured CSV or PDF of the impact summary, scoped to authorised entities |

Impact Analysis works in **both Static and Dynamic view**:
- In Static view: shows the structural blast radius of any future change or current failure
- In Dynamic view: shows the actual run-time blast radius of the selected failing run, with execution status on each downstream node

---

## 13. Interaction: Root-Cause Investigation

**Entry:** Context menu on a failed node → Trace Upstream Root Cause · Root-Cause perspective · Alert deep link when alert type is failure.

This interaction is **Dynamic view only** — it requires a failing run context.

From the selected failing node, the system expands upstream lineage (default 3 levels) and highlights the failure chain — the ordered sequence from the most upstream failing node to the selected failure. Non-chain nodes are dimmed.

**Evidence Cards** (ordered list below the graph, most upstream first):

| Field | Content |
|---|---|
| Role indicator | ROOT CAUSE CANDIDATE · FAILURE PROPAGATION · BLOCKED (Skipped) |
| Node name and platform | Name, entity type, platform icon |
| Failure signal | Observable that indicates failure — freshness delay, quality policy result, error message |
| Causal annotation | Statement linking this node's failure to the next in the chain |
| Actions | Open in source platform · View Policy Result · View Full Logs · View Asset Details |

**AI-Assisted Root Cause (Where ADOC ADM is Enabled):**
- Summarises the failure chain in plain language
- Proposes the most likely root cause with confidence level
- Suggests a remediation action with a link to the upstream asset or source system

---

## 14. Interaction: Column-Level Lineage

**Entry:** Dataset node context menu → View Column Lineage · Column Lineage perspective · Search for a column name.

The canvas zooms into the selected dataset and expands each dataset node to reveal its columns. Edges show the transformation applied between columns.

Column lineage renders for:
- Direct field mappings (passthrough)
- Type-cast transformations (CAST)
- Aggregation derivations (SUM, COUNT, AVG)
- Multi-source joins (column A from table X + column B from table Y → column C)

**Column Node Attributes:**

| Attribute | Description |
|---|---|
| Column name | Field name within the dataset |
| Data type | Declared or inferred type |
| Transformation label | SQL function applied (SUM · CAST · COALESCE · JOIN) |
| Sensitivity label | PII / Confidential / Internal / Public, where catalogued |
| Quality indicator | Whether this column has an active quality check |
| Lineage source | OpenLineage parsing / SQL parsing / Manual annotation |

**Column Search:** Searching a column name from the global search bar opens the parent dataset in Column Lineage view with the column highlighted and its full upstream and downstream trace rendered.

Works in **both Static and Dynamic view**:
- Static: shows the configured column transformations
- Dynamic: shows column-level data volume and quality results for the selected run, where available

---

## 15. Node Specification

### 15.1 Universal Node Attributes

Every node, regardless of type, displays the following:

| Attribute | Requirement |
|---|---|
| Platform icon | Airflow · dbt · Databricks · Delta / S3 · External |
| Entity type label | DAG · Task · Job · Model · Workflow · Dataset · Data Product |
| Name | Business or technical name — whichever is available |
| Status badge | Icon + text label — **never colour alone** |
| Criticality badge | Tier 1 / Tier 2 / Tier 3, where set |
| Quality badge | % score in Static (policy coverage); run-specific % in Dynamic |
| SLA indicator | On Time · At Risk · Breached · Not Set |
| Owner | Team or individual name |
| Restricted indicator | Lock icon when the current user has partial access |

### 15.2 Node Types and Minimum Attributes

| Node Type | Minimum Visible | Additional on Hover |
|---|---|---|
| Airflow DAG | Name, status, owner, schedule summary | Namespace, last run, task count, success rate |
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

### 15.3 Status Encoding (Icon + Colour — Never Colour Alone)

| Status | Icon | Colour |
|---|---|---|
| Succeeded | ✓ | Green |
| Failed | ✗ | Red |
| Running | ► (animated) | Blue |
| Delayed / At Risk | ⚠ | Orange |
| Skipped | — | Grey |
| Unknown | ? | Light grey |

### 15.4 Node Behaviour Differences: Static vs Dynamic

| Attribute | Static View | Dynamic View |
|---|---|---|
| Status badge | Not shown (or shows "last known" greyed) | Shows run-specific status with icon |
| Quality badge | Policy coverage count (e.g. "3 policies") | Run-specific quality score (e.g. 98.4%) |
| Border style | Neutral / ownership-coloured | Status-coloured per run result |
| Details panel | Ownership, domain, SLA definition, policy list | Run status, duration, records in/out, error, policy results |

---

## 16. Edge Specification

### 16.1 Edge Types

| Edge | Meaning | Visual |
|---|---|---|
| Orchestrates | Airflow controls another pipeline | Solid arrow |
| Triggers | Airflow task starts a dbt job or Databricks Workflow | Solid bold arrow |
| Executes | Job executes a model or notebook | Dashed arrow |
| Reads | Pipeline / task consumes a dataset | Arrow from dataset to pipeline |
| Writes | Pipeline / task creates or updates a dataset | Arrow from pipeline to dataset |
| Transforms | Dataset derived from another (dataset-centric view) | Curved arrow between datasets |
| Depends On | Entity depends on another completing first | Dotted arrow |
| Column Derives From | Field in one dataset maps to a field in another | Thin line between column nodes |
| Unknown | Discovered relationship not yet classified | Grey dotted arrow |

### 16.2 Edge Status Overlay (Dynamic View Only)

| State | Visual |
|---|---|
| Successful data flow | Green edge |
| Failed data flow | Red edge, broken animation |
| Skipped / not executed | Grey edge |
| Partial flow (quality warning) | Orange edge |

### 16.3 Edge Detail on Click

| Attribute | Description |
|---|---|
| Source and Target | Entity names and types |
| Relationship Type | Reads / Writes / Triggers / Executes / Transforms / Depends On |
| Discovery Source | OpenLineage / Platform API / Scanner / Manual |
| First Seen | When first detected |
| Last Seen | Most recent confirmed execution |
| Run Reference (Dynamic) | Pipeline run where this edge was last observed |
| Data Volume (Dynamic) | Records or bytes transferred in the selected run |

---

## 17. Data Quality Integration

Quality is embedded in lineage — not a separate view. Every node shows observable health inline.

### 17.1 Quality Signals by View Mode

| Mode | Quality Signal |
|---|---|
| Static | Policy coverage: how many policies are attached and of what type. Does not show pass/fail results. |
| Dynamic | Run-specific results: pass/fail count, affected rows, quality score for the selected run. |

### 17.2 Quality Signals by Node Type

| Node Type | Signal |
|---|---|
| Dataset node | Quality score % · freshness status · policy coverage (Static) or run results (Dynamic) |
| dbt Model | Test pass/fail count · row count · link to failed SQL (Dynamic) |
| Airflow Task | Records in vs records out · quality automation result (Dynamic) |
| Databricks Task | Records processed · reconciliation result if configured (Dynamic) |

### 17.3 Hard-Linked vs Soft-Linked Policies

| Type | Behaviour in Lineage |
|---|---|
| Hard-Linked | Policy runs with the pipeline. Score reflects this specific run's data. Shown as solid score badge. |
| Soft-Linked | Policy has its own schedule. Score reflects most recent execution after this run. Shown with a "~" indicator to signal approximate scope. |

### 17.4 Policies Tab in Details Panel

When a node is selected, the Policies tab shows:
- Policy name and type (Data Quality / Reconciliation / Schema Drift / Data Drift)
- Last execution status and timestamp
- Pass/fail count and affected row count for failures
- Link to the full policy execution report

---

## 18. Node and Edge Interaction Behaviours

### 18.1 Node Interactions

| Interaction | Behaviour |
|---|---|
| Hover | Tooltip: status, owner, last run timestamp, input count, output count, quality score |
| Single click | Opens the details panel for the node; graph remains unchanged |
| Double click | Opens the full pipeline or asset detail page in a new tab |
| Right-click / context menu | Shows contextual actions (see 18.2) |
| Expand | Reveals internal tasks, models, or notebooks within a pipeline node |
| Collapse | Returns a pipeline to its logical view |
| Focus | Re-centres the graph on the selected node; resets visible depth relative to it |
| Pin | Keeps a node visible even when it falls outside the current depth filter |

### 18.2 Node Context Menu Actions

| Action | Available On | Behaviour |
|---|---|---|
| View Details | All | Opens / updates the details panel |
| Trace Upstream Root Cause | Any node (Dynamic) | Switches to Root-Cause perspective; upstream chain expanded |
| View Downstream Impact | Any node | Switches to Impact perspective |
| View Column Lineage | Dataset nodes | Switches to Column Lineage perspective |
| Open in Source Platform | Pipeline / task nodes | Opens entity in Airflow, dbt Cloud, or Databricks UI |
| Open in Data Catalog | Dataset nodes | Opens asset in the data catalog |
| View All Runs | Pipeline nodes | Opens run history for the pipeline |
| View Alerts | Nodes with alerts | Opens alert list scoped to this node |
| Share This View | All | Copies deep link encoding current view mode, perspective, and selected node |

### 18.3 Restricted Nodes

- Rendered as a masked boundary node with a lock icon
- Name replaced with "Restricted Entity"
- Edges to and from the node are shown; no metadata surfaced
- Tooltip: "You do not have access to view this asset"
- No restricted metadata ever reaches the frontend payload

---

## 19. Large Graph Handling

| Scenario | Behaviour |
|---|---|
| More than 50 nodes | Nodes clustered by domain or platform; each cluster expandable with count badge |
| More than 200 edges | Related edges bundled into a single thick arrow with count badge |
| Deep lineage (5+ levels) | Additional levels load progressively on explicit user request |
| High-degree node (20+ connections) | Immediate connections shown first; remaining behind an expand control |
| Circular dependency | Cycle highlighted in red; "View Cycle" opens focused cycle-only subgraph |
| Cross-domain lineage | Nodes grouped by domain with visual separators |
| Repeated micro-pipeline steps | Collapsed to a single logical node by default |

Server-side filtering and progressive loading are mandatory. The frontend renders the initial visible portion before the full graph is available.

---

## 20. Search and Navigation

### 20.1 Global Search

Tenant-aware and RBAC-filtered. Accessible from the global header on all screens.

| Capability | Specification |
|---|---|
| Searchable entities | Pipeline · DAG · Task · Job · Model · Workflow · Dataset · Column · Tag · Owner · Team |
| Auto-suggestion | Up to 10 results grouped by entity type |
| Column search | Returns parent dataset; opens Column Lineage perspective with column highlighted |
| Owner / team search | Returns all pipelines and datasets owned by the person or team |
| Tag search | Returns all tagged entities |

### 20.2 Navigation Behaviour

| Behaviour | Specification |
|---|---|
| Breadcrumb | Domain → Platform → Entity, navigable on every screen |
| Deep links | Every screen, perspective, view mode, run, and selected node has a stable bookmarkable URL |
| Context preservation | Filters, depth, run, view mode, and time range preserved when navigating between nodes |
| Back navigation | Browser back returns to the previous graph state without context loss |

---

## 21. Empty and Error States

| Scenario | Behaviour |
|---|---|
| No lineage found | "No lineage discovered. Discovery status: Pending / Not configured." Link to integration status. |
| Partial lineage — upstream missing | Known lineage shown; upstream boundary marked "Unknown upstream" as a dashed node |
| Partial lineage — downstream missing | Known lineage shown; boundary marked "Consumers not yet discovered" |
| Restricted entity in path | Masked boundary node with lock icon; no metadata surfaced |
| Integration unavailable | Last-known lineage shown with banner: "Lineage from [Platform] is stale. Last synced: [timestamp]." |
| Missing run correlation | Runs shown as separate nodes with "Correlation unavailable" tooltip — not silently merged |
| Missing dataset metadata | Dataset node shown with warning badge; technical identifier only |
| Graph load failure | Current graph preserved; retry control shown; canvas not blanked |
| Dynamic view — no runs found | "No runs recorded for this pipeline. Switch to Static view to explore the structure." |
| Alert entry — run expired / deleted | "This run is no longer available. Showing the latest run instead." — with a link to run history |

---

## 22. Organizational Metadata and Filtering

### 22.1 Org Metadata Carried on All Nodes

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

### 22.2 Filter Dimensions (Canvas — applies to both views)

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

Filter state is persisted in the URL for shareability and bookmarking.

---

## 23. Tenancy and Access Control

| Requirement | Specification |
|---|---|
| Tenant isolation | Users see only entities in authorised tenants; enforced at the API layer |
| Node authorisation | Each pipeline and dataset node supports individual RBAC |
| Edge authorisation | Relationships must not expose metadata of unauthorised source or target entities |
| Masked boundary | Unauthorised entities shown as locked boundary nodes; no metadata surfaced |
| Cross-tenant access | Disabled by default; requires explicit admin enablement |
| Shared links | Deep links re-apply the receiving user's permissions on load; no metadata leaks |
| Export control | Exports contain only entities the exporting user is authorised to see |
| Column sensitivity | PII or confidential columns masked or hidden based on data access role |
| Audit logging | All node access events, searches, exports, and restricted-asset views recorded |

---

## 24. Logs, Events, and Metrics Panel

Slides in from the right when a node or edge is selected. Does not replace the graph. ~30% canvas width.

### 24.1 Panel Tabs

| Tab | Content | Available In |
|---|---|---|
| Overview | Name, platform, type, owner, domain, tags, criticality, SLA, discovery source | Static + Dynamic |
| Run Status | Status, duration, start/end, deviation from baseline | Dynamic only |
| Inputs / Outputs | Datasets read/written in this run; record counts; partition versions | Dynamic only |
| Logs | Error summary for the most recent failure; deep link to full logs in source platform | Dynamic only |
| Events | Chronological: start, complete, retry, failed, SLA breach, schema change | Dynamic only |
| Policies | Linked quality policies; last execution status; reliability score | Static (coverage) + Dynamic (results) |
| Metrics | Records in/out, bytes, duration trend, success rate sparklines | Dynamic only |
| Alerts | Open alerts scoped to this node, grouped by severity | Static + Dynamic |

### 24.2 Metrics Shown (Dynamic View)

| Category | Metrics |
|---|---|
| Execution | Duration (current + 7-day trend) · queue time · retry count · success rate |
| Data | Records read · records written · bytes read · bytes written |
| Freshness | Last update · expected frequency · freshness delay |
| Reliability | 7-day reliability score · 30-day SLA attainment · mean time to recovery |
| Quality | Quality score (latest + 7-day trend) · policy pass rate · test failure count |
| Lineage | Upstream count · downstream count · impacted dataset count |

---

## 25. Non-Functional Requirements

| Area | Requirement |
|---|---|
| **Performance** | Dashboard summary cards: ≤ 2s. Lineage graph initial render (≤50 nodes): ≤ 3s. View mode toggle (Static ↔ Dynamic): ≤ 1s. Additional nodes load progressively without blocking the initial view. |
| **Scalability** | Backend supports server-side filtering, clustering, and progressive loading for graphs with more than 500 nodes. |
| **Accessibility** | WCAG 2.1 AA. Status, criticality, and severity always paired with icon or text — never colour alone. |
| **Responsiveness** | Desktop (1440px+) primary. Large tablet (1024px) supported with simplified layout. |
| **Consistency** | Node and relationship definitions identical across all perspectives, view modes, and platforms. |
| **Traceability** | Every node and edge displays its discovery source (OpenLineage / API / Scanner / Manual). |
| **Security** | Unauthorised metadata never reaches the browser. All filtering and RBAC enforced at the API layer. |
| **Availability** | When a source platform integration is unavailable, last-known lineage shown with a staleness banner. No blank canvas. |
| **Deep Links** | Every screen, perspective, view mode, run, and selected node has a stable, RBAC-respecting bookmarkable URL. |
| **Audit** | All access events, view mode switches, exports, and restricted-asset view attempts are logged and attributed. |

---

## 26. Acceptance Criteria

### A — Dashboard Selection to Lineage

| ID | Criterion |
|---|---|
| LIN-DASH-01 | A user can filter the pipeline list by any combination of domain, team, platform, criticality, SLA status, and alert severity, and select a pipeline to open its lineage in the Pipeline perspective, Static view |
| LIN-DASH-02 | A user can filter the dataset list by any combination of domain, team, criticality, freshness, and quality score, and select a dataset to open its lineage in the Dataset perspective, Static view |
| LIN-DASH-03 | Filter state from the dashboard is carried into the Lineage Explorer canvas without requiring re-selection |
| LIN-DASH-04 | The Recent Failures Timeline shows the last 6 hours of pipeline failures and each failure marker opens the corresponding run in Dynamic view |

### B — Static vs Dynamic View

| ID | Criterion |
|---|---|
| LIN-VIEW-01 | Toggling between Static and Dynamic view on the canvas does not re-centre the graph or reset the selected node, filters, or depth |
| LIN-VIEW-02 | In Static view, nodes show policy coverage counts and ownership; run-specific status and metrics are not shown |
| LIN-VIEW-03 | In Dynamic view, every node and edge is overlaid with the selected run's execution status; the execution timeline is visible |
| LIN-VIEW-04 | The run selector is only accessible in Dynamic view |
| LIN-VIEW-05 | The view mode (static or dynamic) and selected run ID are encoded in the URL so that shared links open in the same state |

### C — Alert Entry to Root Cause

| ID | Criterion |
|---|---|
| LIN-ALERT-01 | An alert deep link opens the Lineage Explorer in Dynamic view with the failing run pre-selected, the failing node pre-selected, and the error summary visible in the details panel — no additional navigation required |
| LIN-ALERT-02 | From the failing node, the engineer activates Root-Cause perspective in one action and sees the upstream failure chain with ordered evidence cards |
| LIN-ALERT-03 | The execution timeline shows all spans across Airflow, dbt, and Databricks correlated under one run; skipped nodes are visually distinct from failed nodes |
| LIN-ALERT-04 | From root-cause view the engineer switches to Impact perspective and sees downstream impacted datasets grouped by criticality tier and owning team |
| LIN-ALERT-05 | A shareable deep link (Dynamic view, same run, same node) is generated in one action and re-applies recipient's RBAC on load |

### D — Cross-Platform Run Correlation

| ID | Criterion |
|---|---|
| LIN-COR-01 | An Airflow DAG run and the dbt and Databricks runs it triggers are shown as a single correlated execution under one root span in the execution timeline |
| LIN-COR-02 | When correlation is unavailable, runs are shown as separate nodes with a "Correlation unavailable" indicator — never silently merged |

### E — Dataset-to-Dataset Lineage (Dataset Perspective)

| ID | Criterion |
|---|---|
| LIN-DS-01 | In the Dataset perspective, transformation pipelines are rendered as labelled edges between dataset nodes; individual tasks are not visible unless the user explicitly expands the edge |
| LIN-DS-02 | Clicking a transformation edge shows the pipeline name, owner team, and last run status without switching perspectives |
| LIN-DS-03 | Column-level lineage is accessible from any dataset node and shows field-to-field transformations including aggregations and joins |

### F — Access Control

| ID | Criterion |
|---|---|
| LIN-SEC-01 | A user cannot see any node, edge, or metadata belonging to an unauthorised tenant — enforced at the API layer |
| LIN-SEC-02 | Restricted nodes in an otherwise accessible graph are shown as masked boundary nodes — not silently removed |
| LIN-SEC-03 | A shared deep link re-applies the recipient's RBAC on load; fewer-access users see a reduced view of the same link |
| LIN-SEC-04 | Exports contain only entities the exporting user is authorised to view |

---

*Document version: 2.2 — Revised to establish Dashboard and Alert as primary entry points; Static (Logical) vs Dynamic (Runtime) as the two fundamental view modes; User Journey Maps as the sole persona-driven section.*
*Owner: Platform Product & Architecture Chapter — IDAF*

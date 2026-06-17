````markdown
# Pipeline Lineage UI/UX Specification

## 1. Purpose

This document defines the UI/UX requirements for visualizing pipeline and data lineage across:

- Apache Airflow DAGs
- dbt jobs and models
- Databricks Workflows, jobs, and tasks
- Input and output data assets

The specification focuses only on lineage, including tenancy, organizational metadata, operational context, persona-based views, micro-frontends, and environment segregation.

---

## 2. Scope

| In Scope | Out of Scope |
|---|---|
| Pipeline-to-pipeline lineage | Pipeline development |
| Pipeline-to-data lineage | Pipeline scheduling |
| Dataset-to-dataset lineage | Data quality rule creation |
| Run-level lineage | Infrastructure administration |
| Cross-platform lineage | Complete log analytics |
| Logs, events, and metrics in lineage context | Pipeline configuration changes |
| Tenant and environment segregation | Business rule management |
| Persona-based lineage views | Data classification |

---

## 3. Supported Platforms and Entities

| Platform | Supported Entities |
|---|---|
| Apache Airflow | DAG, DAG run, task, task instance |
| dbt | Project, environment, job, run, model, source |
| Databricks | Workspace, Workflow, job, run, task, notebook |
| Data platform | Catalog, schema, table, view, file, partition, storage location |

Airflow must be represented as the orchestration layer when it triggers dbt jobs or Databricks Workflows.

---

## 4. Lineage Model

```text
Input Dataset
    |
    v
Airflow DAG
    |
    v
Airflow Task
    |
    +------------------------+
    |                        |
    v                        v
dbt Job                 Databricks Workflow
    |                        |
    v                        v
dbt Model               Databricks Task
    |                        |
    +------------+-----------+
                 |
                 v
          Output Dataset
```

The detailed lineage must also support a collapsed business view:

```text
Input Dataset
    |
    v
Logical Pipeline
    |
    v
Output Dataset
```

The logical pipeline must preserve references to the underlying Airflow, dbt, and Databricks components.

---

## 5. Supported Lineage Relationships

| Source Entity | Relationship | Target Entity |
|---|---|---|
| Airflow DAG | Contains | Airflow task |
| Airflow task | Triggers | dbt job |
| Airflow task | Triggers | Databricks Workflow |
| dbt job | Executes | dbt model |
| Databricks Workflow | Contains | Databricks task |
| Pipeline or task | Reads | Dataset |
| Pipeline or task | Writes | Dataset |
| Dataset | Transformed into | Dataset |
| Pipeline | Depends on | Pipeline |
| Task | Depends on | Task |
| Pipeline run | Consumes | Dataset version |
| Pipeline run | Produces | Dataset version |

---

## 6. Main Lineage Screen

| UI Area | Description |
|---|---|
| Global header | Environment, tenant, domain, time range, search, and saved view |
| Perspective selector | Pipeline, dataset, execution, impact, or root-cause view |
| Filter panel | Platform, status, owner, tags, namespace, domain, and criticality |
| Lineage canvas | Interactive graph of pipeline, task, and dataset nodes |
| Details panel | Metadata, status, inputs, outputs, metrics, logs, and events |
| Run selector | Latest state, historical state, or a specific execution |
| Graph controls | Zoom, focus, expand, collapse, upstream depth, and downstream depth |
| Action bar | Save, share, export, and open in source platform |

---

## 7. Lineage Perspectives

| Perspective | Purpose | Primary Persona |
|---|---|---|
| Pipeline view | Show upstream and downstream pipelines | ETL Pipeline Team |
| Dataset view | Show producers and consumers of a dataset | Data Steward |
| Execution view | Show lineage for a specific pipeline run | Data Operations |
| Impact view | Show downstream impact of a pipeline or dataset change | ETL Team, Data Steward |
| Root-cause view | Trace failures to upstream pipelines or datasets | Data Operations |
| Cross-platform view | Show Airflow, dbt, Databricks, and data assets together | Platform Administrator |
| Business view | Show logical pipelines and data products | Data Owner, Product Owner |

---

## 8. Lineage Node Specification

| Node Type | Minimum Information |
|---|---|
| Airflow DAG | Name, namespace, owner, schedule, environment, latest run status |
| Airflow task | Name, operator, status, retries, start time, and duration |
| dbt job | Name, project, environment, latest run status |
| dbt model | Name, database, schema, materialization, and execution status |
| Databricks Workflow | Name, workspace, latest run status, and duration |
| Databricks task | Name, task type, compute, status, and duration |
| Dataset | Name, namespace, format, owner, freshness, and criticality |
| Dataset version | Version, partition, snapshot, or processing timestamp |
| External source | System name, namespace, connection type, and owner |
| Unknown entity | Technical identifier, discovery source, and unresolved status |

Each node must display:

| Attribute | Requirement |
|---|---|
| Platform | Platform icon and platform name |
| Entity type | DAG, task, job, model, workflow, or dataset |
| Name | Business or technical name |
| Environment | Sandbox, Development, Test, or Production |
| Status | Successful, failed, running, delayed, skipped, or unknown |
| Ownership | Team or individual owner |
| Criticality | Tier 1, Tier 2, or Tier 3 where applicable |
| Access | Restricted indicator where applicable |

Status and environment must not be represented by colour alone.

---

## 9. Node Interactions

| Interaction | Expected Behaviour |
|---|---|
| Hover | Show status, owner, latest run, input count, and output count |
| Single click | Open the node details panel |
| Double click | Open the complete asset or pipeline page |
| Expand | Show internal tasks, models, notebooks, or datasets |
| Collapse | Replace technical components with a logical pipeline node |
| Focus | Make the selected node the centre of the graph |
| Open source | Navigate to Airflow, dbt, Databricks, or the data catalog |
| Restricted node | Hide or mask the node according to the access policy |

---

## 10. Edge Specification

| Edge Type | Meaning |
|---|---|
| Orchestrates | One pipeline controls another pipeline |
| Triggers | A task starts another job or workflow |
| Executes | A job executes a model, notebook, or task |
| Reads | A pipeline or task consumes a dataset |
| Writes | A pipeline or task creates or updates a dataset |
| Transforms | One dataset is transformed into another |
| Depends on | One entity depends on another |
| Unknown | A discovered relationship has not been classified |

Selecting an edge must display:

| Attribute | Description |
|---|---|
| Source | Originating entity |
| Target | Destination entity |
| Relationship | Reads, writes, triggers, executes, or depends on |
| Discovery source | OpenLineage, platform API, scanner, or custom integration |
| First seen | First detected timestamp |
| Last seen | Most recent detected timestamp |
| Run reference | Related pipeline run where available |

---

## 11. Run-Level Lineage

| Capability | Requirement |
|---|---|
| Run selection | Select a specific Airflow, dbt, or Databricks run |
| Run correlation | Link the Airflow run with triggered dbt or Databricks runs |
| Input data | Show datasets and versions consumed by the run |
| Output data | Show datasets, tables, files, or partitions produced |
| Status overlay | Show successful, failed, running, retried, and skipped nodes |
| Partial execution | Identify branches that did not execute |
| Historical comparison | Compare lineage between two runs |
| Data timestamps | Show event time, processing time, and output update time |

Run correlation should use the following identifiers:

| Identifier | Purpose |
|---|---|
| Correlation ID | Connect executions across platforms |
| Airflow DAG Run ID | Identify the orchestration run |
| Airflow Task Instance ID | Identify the triggering task |
| dbt Run ID | Identify the dbt execution |
| Databricks Run ID | Identify the Databricks execution |
| Dataset Version | Identify the data consumed or produced |

---

## 12. Organizational Metadata

| Metadata Group | Attributes |
|---|---|
| Tenant | Tenant ID and tenant name |
| Organization | Division, department, and business unit |
| Geography | Region, country, and legal entity |
| Domain | Business domain, data domain, and subdomain |
| Product | Product, application, and data product |
| Team | Owning team, operating team, and support team |
| Project | Project, program, and cost centre |
| Environment | Sandbox, Development, Test, and Production |
| Criticality | Tier 1, Tier 2, and Tier 3 |
| Ownership | Technical owner, data owner, and data steward |
| Namespace | Workspace, catalog, schema, bucket, and DAG namespace |
| Tags | System-generated and user-defined tags |

Organizational metadata may be sourced from:

- Platform metadata
- Deployment configuration
- Tags
- Namespaces
- Data catalog
- Organizational metadata registry
- Identity and access management groups

---

## 13. Filtering Requirements

| Filter | Example Values |
|---|---|
| Environment | Sandbox, Development, Test, Production |
| Platform | Airflow, dbt, Databricks |
| Entity type | DAG, task, job, model, workflow, dataset |
| Tenant | Authorized tenants |
| Organization | Division, department, business unit |
| Domain | Business domain or data domain |
| Team | Owning team or operating team |
| Owner | Technical owner, data owner, data steward |
| Status | Successful, failed, running, delayed, skipped, unknown |
| Criticality | Tier 1, Tier 2, Tier 3 |
| Namespace | Workspace, catalog, schema, bucket |
| Tags | System and custom tags |
| Time | Latest, relative period, custom period, specific run |
| Lineage depth | One to five levels or complete lineage |

Filter values must only contain entities that the current user is authorized to view.

---

## 14. Tenancy and Access Control

| Requirement | Specification |
|---|---|
| Tenant isolation | Users must only see entities belonging to authorized tenants |
| Backend enforcement | Tenant filtering must occur before data is returned to the UI |
| Domain isolation | Access may be restricted by domain, project, team, workspace, or namespace |
| Node authorization | Each pipeline and dataset node must support authorization |
| Edge authorization | Relationships must not expose unauthorized source or target entities |
| Masked boundary | Restricted entities may be represented as masked boundary nodes |
| Cross-tenant access | Disabled by default |
| Shared links | Shared URLs must reapply the receiving user's permissions |
| Export control | Exported lineage must contain authorized entities only |
| Audit | Searches, exports, and restricted asset access must be recorded |

Unauthorized metadata must not be included in the frontend payload.

---

## 15. Logs, Events, and Metrics

Logs, events, and metrics must be available from the selected lineage node without replacing the lineage graph.

| Category | Information |
|---|---|
| Logs | Error summary, recent logs, log source, and source-system link |
| Events | Start, completion, retry, failure, SLA breach, and schema change |
| Execution metrics | Duration, queue time, retries, task count, and success rate |
| Data metrics | Records read, records written, bytes read, and bytes written |
| Freshness metrics | Last update, expected update, and freshness delay |
| Reliability metrics | Failure rate, SLA attainment, and recovery time |
| Lineage metrics | Upstream count, downstream count, and impacted dataset count |

The UI should display summarized logs and provide a deep link to the source platform for complete logs.

---

## 16. Persona-Based Views

| Persona | Default View | Primary Information |
|---|---|---|
| Data Operations | Execution and root-cause lineage | Failures, retries, duration, logs, and affected outputs |
| ETL Pipeline Team | Detailed technical lineage | DAG tasks, dbt models, Databricks tasks, and dependencies |
| Data Steward | Dataset-centric lineage | Ownership, sources, transformations, consumers, and freshness |
| Data Owner | Business-level lineage | Data products, critical datasets, and business impact |
| Platform Administrator | Cross-platform lineage | Tenants, environments, integrations, and unresolved entities |
| Product Owner | Collapsed logical lineage | Pipeline health, ownership, criticality, and data products |
| Support Team | Incident lineage | Failed run, error, responsible team, and impacted datasets |

Persona views must be configurable perspectives within the same lineage application.

---

## 17. Environment-Based Behaviour

| Capability | Sandbox | Development | Test | Production |
|---|---|---|---|---|
| Default lineage depth | One level | Two levels | Two levels | One level |
| Task-level detail | Optional | Enabled | Enabled | On demand |
| Logs | Recent logs | Detailed logs | Detailed logs | Restricted summary |
| Run history | Limited | Configurable | Configurable | Retention-policy based |
| Dataset versions | Optional | Recommended | Required where available | Required for critical data |
| Cross-platform correlation | Best effort | Enabled | Enabled | Required |
| Unresolved entities | Visible | Visible | Warning | Warning and monitored |
| Metadata validation | Optional | Warning | Required | Required |
| Export | Policy based | Policy based | Restricted | Restricted and audited |
| Access control | Tenant-based | Tenant and team-based | Tenant and team-based | Tenant, domain, and asset-based |

Lineage from different environments must not be merged by default.

Cross-environment comparison must require an explicit user action.

---

## 18. Micro-Frontend Architecture

| Micro-Frontend | Responsibility |
|---|---|
| Lineage Canvas | Graph rendering, expansion, collapse, zoom, focus, and selection |
| Filter Panel | Metadata, environment, platform, status, and time filtering |
| Node Details | Pipeline, task, model, workflow, and dataset information |
| Run Explorer | Run selection, run history, and run comparison |
| Operations Panel | Logs, events, metrics, failures, and SLA information |
| Impact Analysis | Upstream and downstream impact visualization |
| Search | Search pipelines, datasets, owners, namespaces, and tags |
| Saved Views | Save and share persona-specific perspectives |
| Access Boundary | Handle restricted and masked lineage nodes |

The configuration hierarchy must be:

```text
Global
    |
    v
Tenant
    |
    v
Environment
    |
    v
Organizational Domain
    |
    v
Persona
    |
    v
Individual User
```

Configurable elements may include:

| Configuration | Examples |
|---|---|
| Visible micro-frontends | Show or hide Operations Panel or Impact Analysis |
| Default perspective | Pipeline, dataset, execution, or business view |
| Default filters | Tenant, domain, team, platform, and environment |
| Lineage depth | Number of upstream and downstream levels |
| Node attributes | Owner, status, criticality, or freshness |
| Available actions | Export, share, source navigation |
| Displayed metrics | Duration, retries, freshness, records processed |
| Graph layout | Left-to-right, top-to-bottom, or grouped |
| Saved views | Persona, team, or user-specific saved configurations |

---

## 19. Search and Navigation

| Capability | Requirement |
|---|---|
| Global search | Search by pipeline, DAG, task, model, workflow, dataset, tag, or owner |
| Auto-suggestion | Suggestions must be tenant-aware and authorization-aware |
| Graph focus | A selected result becomes the central graph node |
| Breadcrumb | Show environment, tenant, domain, platform, and entity |
| Deep link | Each lineage view and selected node must have a stable URL |
| Context preservation | Preserve filters, run, and time range during navigation |
| Source navigation | Open authorized entities in Airflow, dbt, Databricks, or the catalog |
| Back navigation | Return to the previous graph without losing context |

---

## 20. Large Graph Handling

| Scenario | UI Behaviour |
|---|---|
| Too many nodes | Display summarized clusters |
| Too many edges | Bundle related edges |
| Deep lineage | Load additional levels progressively |
| High-degree node | Show immediate relationships first |
| Repeated technical steps | Collapse into a logical pipeline |
| Cross-domain lineage | Group nodes by domain or namespace |
| Cross-platform lineage | Group nodes by platform |
| Circular dependency | Highlight the cycle and provide a focused cycle view |

The backend must support server-side filtering and progressive lineage loading.

---

## 21. Empty and Error States

| Scenario | UI Behaviour |
|---|---|
| No lineage found | Show discovery status and recommended action |
| Partial lineage | Display known lineage and mark unresolved boundaries |
| Unauthorized entity | Hide or mask the entity according to policy |
| Integration unavailable | Show last synchronized lineage and synchronization status |
| Missing run correlation | Display platform runs separately |
| Missing dataset metadata | Show the technical identifier and an incomplete metadata warning |
| Lineage loading failure | Preserve the current graph and provide a retry action |
| Stale lineage | Show the last refresh timestamp and stale-data warning |

---

## 22. Non-Functional UX Requirements

| Area | Requirement |
|---|---|
| Performance | Load summarized lineage before detailed nodes |
| Scalability | Use server-side filtering, clustering, and progressive loading |
| Accessibility | Do not represent status or environment using colour alone |
| Consistency | Use consistent node and relationship definitions across platforms |
| Traceability | Every node and edge must identify its discovery source |
| Security | Unauthorized metadata must not reach the browser |
| Observability | Monitor API latency, graph load time, errors, and incomplete responses |
| Responsiveness | Support desktop and large tablet layouts |
| Availability | Display the last known lineage when a source platform is unavailable |

---

## 23. Minimum Acceptance Criteria

| ID | Acceptance Criterion |
|---|---|
| LIN-01 | A user can search for an Airflow DAG and view its input and output datasets |
| LIN-02 | An Airflow task triggering dbt or Databricks is shown as a trigger relationship |
| LIN-03 | A dbt job can be expanded into individual models |
| LIN-04 | A Databricks Workflow can be expanded into individual tasks |
| LIN-05 | A user can identify datasets consumed and produced by a specific run |
| LIN-06 | Lineage can be filtered by tenant, environment, domain, platform, owner, namespace, and tags |
| LIN-07 | Unauthorized nodes and metadata are not returned to the frontend |
| LIN-08 | Selecting a failed node displays related logs, events, and metrics |
| LIN-09 | Data Operations and Data Steward personas receive different default views |
| LIN-10 | Sandbox, Development, Test, and Production lineage are separated by default |
| LIN-11 | Large lineage graphs support progressive expansion |
| LIN-12 | Every node and relationship identifies its discovery source |
| LIN-13 | Shared links reapply the receiving user's access permissions |
| LIN-14 | Airflow, dbt, and Databricks runs can be correlated using common identifiers |
| LIN-15 | Detailed technical lineage can be collapsed into a logical pipeline view |
````

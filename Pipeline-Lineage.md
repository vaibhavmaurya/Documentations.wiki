````markdown
# Pipeline Monitoring and Lineage Platform

## UX/UI Functional Specification

---

## 1. Document Purpose

This document defines the user experience and user interface requirements for a unified Pipeline Monitoring and Lineage Platform.

The platform will monitor and visualize pipelines implemented using:

- Apache Airflow DAGs
- dbt jobs
- dbt models
- Databricks Workflows
- Databricks Jobs
- Databricks notebooks
- SQL and Spark processing
- Other supported pipeline and orchestration technologies

Airflow is commonly used as the top-level orchestration platform. An Airflow DAG may:

- Trigger a dbt job.
- Trigger a Databricks Workflow.
- Trigger a Databricks Job.
- Execute SQL or Python tasks.
- Wait for an upstream pipeline or dataset.
- Trigger another Airflow DAG.
- Publish or consume a dataset event.
- Coordinate processing across multiple platforms.

The platform must provide a unified experience for:

1. Pipeline discovery
2. Pipeline health monitoring
3. Pipeline run monitoring
4. Cross-platform execution visualization
5. Logs, events, and metrics
6. Input and manufactured dataset lineage
7. Run-specific data lineage
8. Environment-based filtering
9. Tenant-aware access
10. Persona-specific visualizations
11. Micro-frontend customization

---

## 2. Platform Scope

| Capability | Description |
|---|---|
| Pipeline inventory | Discover Airflow, dbt, Databricks, and other supported pipelines |
| Pipeline monitoring | Monitor pipeline status, reliability, delays, failures, and duration |
| Run monitoring | Monitor each individual execution of a pipeline |
| Task monitoring | Monitor Airflow tasks, dbt models, Databricks tasks, notebooks, and SQL operations |
| Cross-platform correlation | Correlate an Airflow task with the dbt or Databricks execution that it triggered |
| Logs | Display correlated logs from Airflow, dbt, Databricks, Spark, SQL, and platform integrations |
| Events | Display pipeline, task, dataset, deployment, alert, and incident events |
| Metrics | Display reliability, performance, freshness, data-volume, and infrastructure metrics |
| Execution lineage | Show what pipeline, task, job, workflow, or model triggered another component |
| Data lineage | Show which datasets were consumed and which datasets were manufactured |
| Run lineage | Show the datasets actually read and written during a selected execution |
| Environment management | Filter and compare pipelines across development, test, UAT, staging, and production |
| Tenancy | Ensure users see only their authorized pipelines, datasets, logs, metrics, and lineage |
| Organization metadata | Enrich assets with organizational, ownership, project, product, tag, and namespace metadata |
| Persona views | Present appropriate dashboards and details for different user roles |
| Micro-frontends | Deliver independently deployable and configurable UI modules |

---

## 3. Core Design Principles

| Principle | UX Requirement |
|---|---|
| Tenant-aware by design | Users must only see assets and telemetry they are authorized to access |
| Environment-aware by design | Every pipeline, run, dataset, alert, incident, log, metric, and lineage relationship must carry environment context |
| Unified but not flattened | Airflow, dbt, and Databricks must use common navigation while preserving technology-specific details |
| Execution and lineage separation | The execution graph explains what ran; the lineage graph explains what data was consumed and manufactured |
| Run-specific evidence | The platform must distinguish expected lineage from lineage actually observed during execution |
| Progressive disclosure | Business users receive simplified views while engineering users can drill into detailed technical information |
| Persistent context | Tenant, environment, organization, time range, pipeline, run, and task context must persist across modules |
| Metadata-driven navigation | Pipelines and datasets must be searchable and filterable through organization, ownership, tags, namespaces, products, and projects |
| Persona-driven UX | Default dashboards and levels of detail must vary according to the user persona |
| Micro-frontend extensibility | UI capabilities must be independently deployable, configurable, and replaceable |
| Secure by backend enforcement | The frontend must not be treated as the authorization boundary |
| Clear operational status | Status must not be represented only through colour |

---

## 4. Terminology

| Term | Definition |
|---|---|
| Pipeline | A logical processing flow consisting of one or more tasks, jobs, models, workflows, or notebooks |
| Logical Pipeline | A pipeline identity that remains the same across multiple environments |
| Physical Pipeline | An environment-specific deployed instance of a logical pipeline |
| Pipeline Definition | The designed structure and configuration of a pipeline |
| Pipeline Run | One execution instance of a pipeline |
| Task | The smallest execution unit displayed in the platform |
| Remote Job | A dbt or Databricks execution triggered by an Airflow task |
| Dataset | A table, view, file, object, stream, topic, or other data asset |
| Input Dataset | A dataset read or consumed by a pipeline |
| Intermediate Dataset | A dataset created during processing but not necessarily published as the final output |
| Manufactured Dataset | A dataset created, enriched, transformed, or published by a pipeline |
| Orchestration Lineage | Relationships among DAGs, tasks, jobs, workflows, and models |
| Static Lineage | Expected lineage derived from code, configuration, SQL parsing, catalogs, or pipeline definitions |
| Dynamic Lineage | Lineage observed from runtime execution events |
| Run Lineage | Data relationships observed during one specific pipeline run |
| Column Lineage | Relationships between source and target columns |
| Blast Radius | Downstream pipelines, datasets, products, or consumers that may be affected by a failure |
| Tenant | A logical boundary used to isolate pipelines, datasets, telemetry, and users |
| Environment | A deployment stage such as development, test, UAT, staging, or production |
| Perspective | A UI arrangement optimized for a persona or operational purpose |
| Namespace | A logical technical grouping used for organization and filtering |
| Data Product | A managed collection of data assets delivered for a defined business purpose |

---

## 5. Tenant and Organizational Model

### 5.1 Organizational Hierarchy

The platform must support a configurable organizational hierarchy.

A typical hierarchy may be:

```text
Enterprise
└── Division
    └── Department
        └── Business Domain
            └── Team
                └── Project
                    └── Data Product
```

Not every organization is required to use every level.

The hierarchy must be configurable by the platform administrator.

### 5.2 Tenant Types

A tenant may represent:

- Enterprise
- Division
- Department
- Business domain
- Team
- Project
- Data product
- Legal entity
- Country
- Region
- A combination of organizational attributes

### 5.3 Tenant-Aware Access Requirements

| UI Area | Tenant Requirement |
|---|---|
| Global search | Unauthorized pipeline and dataset names must not appear |
| Search suggestions | Unauthorized names and metadata must not be exposed |
| Dashboard | Counts and summaries must include only authorized assets |
| Pipeline inventory | Users must see only pipelines they are authorized to access |
| Pipeline details | Metadata and technical information must follow authorization policies |
| Runs | Run details must inherit authorization from the pipeline |
| Logs | Log access must follow tenant, role, and sensitivity rules |
| Events | Event data and event payloads must be filtered before display |
| Metrics | Metrics must not expose unauthorized asset counts or names |
| Alerts | Alerts must only be displayed to authorized users |
| Incidents | Incident details must follow affected asset authorization |
| Datasets | Dataset metadata and content references must follow tenant authorization |
| Lineage | Unauthorized nodes must be hidden or represented as restricted nodes |
| Export | Exported information must use the same authorization rules as the UI |
| Saved views | Shared views must not expose assets inaccessible to the recipient |
| Native links | Links to Airflow, dbt, or Databricks must be displayed only where access is permitted |

### 5.4 Cross-Tenant Lineage

Where a lineage path crosses tenant boundaries, the UI must support the following representation modes:

| Mode | Behaviour |
|---|---|
| Fully visible | The user is authorized to access both upstream and downstream assets |
| Restricted node | The dependency is visible, but asset name and technical details are hidden |
| Hidden relationship | The node and relationship are completely hidden |
| Aggregated boundary | The UI displays an authorized summary such as `External upstream tenant` |

The representation mode must be configurable by policy.

Example restricted node:

```text
Restricted Upstream Dataset
Environment: Production
Access: Not authorized
```

The UI must not expose:

- Unauthorized dataset names
- Storage paths
- SQL statements
- Connection details
- Owner names
- Project names
- Schema details
- Run identifiers

---

## 6. Pipeline and Dataset Metadata Model

Each pipeline and dataset must be enriched with organizational and operational metadata.

### 6.1 Pipeline Metadata

| Category | Metadata Fields |
|---|---|
| Identity | Pipeline ID, logical pipeline ID, display name, technical name, description |
| Technology | Airflow, dbt, Databricks Workflow, Databricks Job, custom pipeline |
| Organization | Division, department, domain, team, project |
| Product | Application, platform, data product, business capability |
| Ownership | Business owner, technical owner, support team, on-call team |
| Environment | Development, test, UAT, staging, production |
| Platform location | Cloud, region, account, workspace, cluster, namespace |
| Criticality | Tier 1, Tier 2, Tier 3 |
| Lifecycle | Onboarding, active, deprecated, retired |
| Schedule | Scheduled, event-driven, manual, continuous |
| Reliability | SLO, expected duration, freshness target, completion target |
| Operations | Runbook, support channel, escalation path |
| Source control | Repository, branch, release, commit ID |
| Deployment | Deployment ID, release version, deployed time |
| Discovery | Tags, namespace, labels, custom attributes |
| Lineage | Lineage source, confidence, last observation time |
| Telemetry | Log availability, event availability, metric availability |

### 6.2 Dataset Metadata

| Category | Metadata Fields |
|---|---|
| Identity | Dataset ID, display name, technical name, description |
| Type | Table, view, file, object, stream, topic, API output |
| Organization | Division, department, domain, team, project |
| Product | Data product, business capability |
| Ownership | Business owner, technical owner, steward |
| Environment | Development, test, UAT, staging, production |
| Platform location | Catalog, schema, database, storage location, workspace |
| Criticality | Tier 1, Tier 2, Tier 3 |
| Freshness | Last update, expected update, freshness status |
| Lifecycle | Active, deprecated, retired |
| Discovery | Tags, namespace, labels |
| Lineage | Producing pipelines, consuming pipelines, confidence |
| Quality | Quality status where available |
| Volume | Records, files, bytes where available |

### 6.3 Metadata Sources

Metadata may be obtained from:

- Airflow DAG definitions
- Airflow task metadata
- dbt manifest
- dbt run results
- dbt catalog
- Databricks Jobs API
- Databricks Workflows metadata
- Databricks system tables
- Unity Catalog
- AWS Glue Data Catalog
- OpenLineage events
- SQL parsing
- Spark execution metadata
- CI/CD systems
- Git repositories
- Service catalogs
- Configuration management systems
- Manual enrichment
- Automated mapping rules

### 6.4 Metadata Source Visibility

The UI should display the source of important metadata.

Example:

```text
Technical Owner: Finance Data Engineering
Source: Enterprise Service Catalog
Last synchronized: 18 minutes ago
```

The platform must distinguish among:

- Source-system metadata
- Centrally managed metadata
- User-maintained metadata
- Automatically inferred metadata

---

## 7. Environment Model

Environment handling must be explicit throughout the platform.

Environment must not be treated as only a dashboard filter.

Environment must be part of:

- Pipeline identity
- Dataset identity
- Run identity
- Log context
- Event context
- Metric context
- Alert context
- Incident context
- Lineage node identity
- Lineage edge identity
- Deployment identity
- Saved view context
- URL and navigation state

### 7.1 Supported Environments

The platform must support configurable environments.

A standard configuration may include:

| Environment | Purpose |
|---|---|
| Development | Individual or team development and experimentation |
| Test | Functional and integration testing |
| UAT | Business and user acceptance testing |
| Staging | Production-like validation before release |
| Production | Live operational processing |

Additional environment names may be configured, such as:

- Sandbox
- QA
- Pre-production
- Performance
- Disaster recovery
- Training
- Demo

### 7.2 Required Environment Metadata

| Field | Description |
|---|---|
| `environment_id` | Stable technical environment identifier |
| `environment_name` | User-facing environment name |
| `environment_category` | Production or non-production |
| `environment_order` | Logical environment sequence |
| `logical_pipeline_id` | Pipeline identity shared across environments |
| `physical_pipeline_id` | Environment-specific pipeline identifier |
| `logical_dataset_id` | Dataset identity shared across environments |
| `physical_dataset_id` | Environment-specific dataset identifier |
| `cloud_provider` | AWS, Azure, GCP, or other |
| `cloud_account` | Cloud account or subscription |
| `region` | Cloud or platform region |
| `workspace` | Airflow, dbt, or Databricks workspace |
| `namespace` | Technical namespace |
| `deployment_version` | Environment-specific deployed version |
| `is_production` | Explicit production indicator |

Environment must not be inferred only through:

- Naming conventions
- Workspace names
- Database prefixes
- Tags
- Storage paths

These values may support discovery, but the environment must be stored explicitly.

---

## 8. Global Environment Selector

The environment selector must be a first-class control in the global application header.

### 8.1 Selector Behaviour

| Requirement | Expected Behaviour |
|---|---|
| Visibility | The active environment scope must always be visible |
| Text label | Environment must be displayed as text and not only as colour |
| Default | Default environment must be configurable by persona and tenant |
| Single selection | Supported for pipeline, run, and lineage investigation |
| Multiple selection | Supported for inventory, reporting, metrics, and comparison |
| Persistence | Selection must persist across compatible modules |
| URL context | Environment must be represented in deep links |
| Saved views | Environment selection must be saved with dashboards and filters |
| Tenant dependency | Only environments available in the selected tenant must be shown |
| Production warning | Production must be visually and textually identifiable |
| Reset | Users must be able to reset to the persona default |
| Last used | The platform may remember the user’s last environment selection |
| Access validation | Environment options must respect authorization |

### 8.2 Persona Default Environments

| Persona | Default Environment |
|---|---|
| Data Operations | Production |
| ETL Pipeline Team | Last used or team-configured default |
| Data Steward | Production |
| Platform Engineering | All authorized environments |
| Business or Data Product Owner | Production |
| Administrator | All authorized environments |

### 8.3 Environment Header Presentation

The selected environment must appear in:

- Global header
- Dashboard header
- Pipeline details header
- Run details header
- Execution graph
- Lineage graph
- Dataset details
- Logs view
- Events view
- Metrics view
- Alert details
- Incident details
- Service-level view
- Exported reports

Example:

```text
Tenant: Finance Division
Environment: Production
Time Range: Last 24 Hours
Perspective: Data Operations
```

---

## 9. Environment Filtering Across UI Modules

Environment filtering must be applied consistently throughout the platform.

| UI Module | Environment Filtering Requirement |
|---|---|
| Dashboard | All counts, cards, charts, and summaries must recalculate according to selected environments |
| Pipeline inventory | Users can filter and group pipelines by one or multiple environments |
| Pipeline details | Users can switch between environment deployments of the same logical pipeline |
| Run inventory | Only runs from selected environments must be shown |
| Run details | Environment is fixed according to the selected run |
| Execution graph | Nodes must belong to the selected run and environment unless comparison mode is active |
| Dataset inventory | Dataset discovery must support environment filtering |
| Dataset details | Environment must always be displayed |
| Static lineage | The graph must default to the selected environment |
| Dynamic lineage | Runtime lineage must inherit environment from the execution |
| Run lineage | Environment is fixed according to the selected run |
| Logs | Logs must be filtered using environment, workspace, pipeline, and run |
| Events | Events must follow the selected environment unless comparison mode is enabled |
| Metrics | Metrics must support single-environment and multi-environment comparison |
| Alerts | Production and non-production alerts must be separately filterable |
| Incidents | Every incident must state affected environments |
| Service levels | Production and non-production SLOs must be separated |
| Deployments | Deployment history must be grouped and filtered by environment |
| Coverage | Telemetry and lineage coverage must be filterable by environment |
| Search | Search results must display and filter by environment |
| Saved views | Environment context must be retained |
| Export | Environment scope must be visible in exported output |
| Administration | Environment mapping, ordering, and policy must be configurable |

### 9.1 Empty Results

Where no assets are available for the selected environment, the UI must display an explicit message.

Example:

```text
No pipelines were found in the UAT environment for the selected tenant and filters.
```

The UI must not silently fall back to another environment.

### 9.2 Environment Filter Conflict

Where another filter conflicts with the selected environment, the UI should explain the conflict.

Example:

```text
The selected Databricks workspace is available only in Production.
Change the environment or remove the workspace filter.
```

---

## 10. Logical Pipeline Across Environments

The same logical pipeline may have multiple physical deployments.

Example:

```text
Customer Revenue Pipeline
├── Development
│   └── airflow-dev.customer_revenue
├── Test
│   └── airflow-test.customer_revenue
├── UAT
│   └── airflow-uat.customer_revenue
└── Production
    └── airflow-prod.customer_revenue
```

### 10.1 Environment Switching

The Pipeline Details page must provide an environment switcher.

When the user changes environment, the UI should retain where applicable:

- Pipeline context
- Active tab
- Selected time range
- Selected metric
- Selected graph depth
- Selected lineage perspective
- Selected ownership or metadata panel

The UI must display a message when the logical pipeline does not exist in the selected environment.

Example:

```text
Customer Revenue Pipeline is not deployed in the UAT environment.
```

### 10.2 Environment Deployment Status

The logical pipeline summary should display environment deployment availability.

| Environment | Deployment Status | Health | Version |
|---|---|---|---|
| Development | Deployed | Healthy | `2.8.1-dev` |
| Test | Deployed | Healthy | `2.8.1-rc1` |
| UAT | Not deployed | Not applicable | Not available |
| Production | Deployed | Degraded | `2.7.5` |

---

## 11. Cross-Environment Comparison

Users must be able to compare two environments for the same logical pipeline.

The comparison must be an explicit mode.

The UI must not combine multiple environments into one graph without clear labels.

### 11.1 Comparison Areas

| Comparison Area | Differences to Display |
|---|---|
| Pipeline structure | Missing, additional, or changed tasks |
| Airflow configuration | Schedule, parameters, retries, pools, connections |
| Remote execution | Different dbt jobs or Databricks Workflows |
| dbt structure | Different models, sources, tests, or dependencies |
| Databricks structure | Different jobs, tasks, clusters, notebooks, or parameters |
| Deployment | Release, branch, commit, image, notebook revision |
| Runtime | Duration, queue time, retries, failures |
| Input lineage | Different input datasets |
| Intermediate lineage | Different intermediate datasets |
| Output lineage | Different manufactured datasets |
| Schema | Column and data-type differences where available |
| Metrics | Reliability, duration, compute, records, and bytes |
| Service levels | Different SLO targets and thresholds |
| Telemetry | Missing logs, events, metrics, or lineage |
| Ownership | Different owner, team, project, or data product metadata |

### 11.2 Comparison Presentation

The UI should support:

- Side-by-side table comparison
- Side-by-side graph comparison
- Overlay graph with clear environment labels
- Difference-only view
- Added, removed, and changed indicators
- Version and deployment summary
- Exportable comparison report

---

## 12. Cross-Environment Lineage

Cross-environment lineage must be explicitly identified.

Examples:

```text
Production pipeline → Development dataset
UAT pipeline → Production dataset
Development pipeline → Production reference dataset
Test pipeline → Production output dataset
```

### 12.1 Cross-Environment Requirements

The UI must:

- Display environment on every pipeline node.
- Display environment on every dataset node.
- Store environment on every lineage edge.
- Visually distinguish cross-environment relationships.
- Support a `Cross-environment only` filter.
- Support a `Production boundary violations` filter.
- Identify non-production pipelines reading production datasets.
- Identify non-production pipelines writing production datasets.
- Identify production pipelines reading non-production datasets.
- Identify production pipelines writing non-production datasets.
- Display whether the relationship is allowed, approved, warned, or prohibited.
- Display the responsible owner and project where authorized.
- Provide policy reference or explanation where available.

### 12.2 Environment Policy Status

| Status | Meaning |
|---|---|
| Allowed | Relationship is permitted by environment policy |
| Approved exception | Relationship has an approved exception |
| Warning | Relationship requires review |
| Violation | Relationship violates environment policy |
| Unknown | Policy could not be evaluated |
| Not evaluated | No environment policy is configured |

### 12.3 Cross-Environment Edge Example

```text
Source:
  Dataset: finance_reference
  Environment: Production

Target:
  Pipeline: customer_revenue_test
  Environment: Test

Relationship:
  Reads

Policy Status:
  Approved exception
```

---

## 13. Personas and Default Perspectives

### 13.1 Persona Summary

| Persona | Primary Questions | Default Environment | Default Visuals | Technical Depth |
|---|---|---|---|---|
| Data Operations | What failed, what is delayed, and what is impacted? | Production | Health, failures, incidents, SLOs, blast radius | High |
| ETL Pipeline Team | Why did my pipeline fail or become slower? | Last used or team default | Runs, execution graph, logs, metrics, deployments | Very high |
| Data Steward | Which pipeline manufactures or changes a dataset? | Production | Dataset lineage, ownership, freshness, lineage gaps | Medium |
| Platform Engineering | Are platform integrations and collectors healthy? | All authorized | Coverage, ingestion lag, platform health, connector status | High |
| Business or Data Product Owner | Is the data product available and current? | Production | Product health, freshness, incidents, dependencies | Low |
| Administrator | How are tenants, environments, metadata, and perspectives configured? | All authorized | Administration, policy, mappings, configuration | High |

### 13.2 Persona-Specific Capabilities

| Capability | Data Ops | ETL Team | Data Steward | Platform Team | Business Owner |
|---|---:|---:|---:|---:|---:|
| Pipeline health | Yes | Yes | Summary | Yes | Summary |
| Task-level graph | Yes | Yes | Hidden by default | Yes | No |
| Raw logs | Yes | Yes | Restricted | Yes | No |
| Infrastructure metrics | Yes | Yes | No | Yes | No |
| Dataset lineage | Yes | Yes | Yes | Yes | Summary |
| Run lineage | Yes | Yes | Yes | Yes | Summary |
| Column lineage | Optional | Yes | Yes | Optional | No |
| Blast radius | Yes | Yes | Yes | Yes | Summary |
| Deployment comparison | Optional | Yes | No | Yes | No |
| Cross-environment comparison | Yes | Yes | Yes | Yes | No |
| Cross-environment policy | Yes | Yes | Yes | Yes | Summary |
| Ownership editing | No | Limited | Yes | Limited | No |
| Tenant administration | No | No | No | Limited | No |

---

## 14. Persona-Specific Dashboard Requirements

### 14.1 Data Operations Dashboard

The default dashboard should include:

- Failed production pipelines
- Delayed production pipelines
- Running Tier 1 pipelines
- Active incidents
- Critical alerts
- SLO breaches
- Freshness breaches
- Downstream datasets at risk
- Pipelines without a recent successful run
- Top failure causes
- Mean time to detect
- Mean time to recover

### 14.2 ETL Pipeline Team Dashboard

The default dashboard should include:

- Pipelines owned by the team
- Environment distribution
- Recent deployments
- Failed runs
- Slowest pipelines
- Slowest tasks
- Retry frequency
- Input and output changes
- Data-volume trends
- Development-to-production differences
- Pipelines missing logs, metrics, or lineage

### 14.3 Data Steward Dashboard

The default dashboard should include:

- Governed datasets
- Pipelines producing governed datasets
- Datasets with missing owners
- Pipelines with incomplete lineage
- Datasets with freshness breaches
- Cross-environment lineage warnings
- Production datasets written by non-production pipelines
- Data products with missing upstream lineage
- Recently changed lineage
- Retired datasets still being consumed

### 14.4 Platform Engineering Dashboard

The default dashboard should include:

- Connector health
- Metadata ingestion status
- OpenLineage ingestion lag
- Log ingestion lag
- Metric ingestion lag
- Workspace coverage
- Environment coverage
- Pipelines missing telemetry
- Integration API failures
- Tenant mapping failures
- Namespace mapping failures

### 14.5 Business or Data Product Owner Dashboard

The default dashboard should include:

- Data product health
- Production freshness
- Last successful update
- Active incidents
- Critical upstream dependencies
- Downstream business impact
- SLO compliance
- Reliability trend

Every dashboard widget must display its environment scope.

Example:

```text
Failed Pipelines
Environment: Production
Time Range: Last 24 Hours
Count: 7
```

---

## 15. Information Architecture

### 15.1 Primary Navigation

```text
Home
Pipelines
Runs
Lineage
Datasets
Alerts and Incidents
Service Levels
Coverage
Saved Views
Administration
```

Menu visibility must depend on:

- Role
- Persona
- Tenant
- Environment access
- Feature configuration
- Perspective configuration

### 15.2 Global Header

The global header must contain:

- Tenant selector
- Environment selector
- Time-range selector
- Global search
- Active persona or perspective
- Saved view control
- Notifications
- User profile

### 15.3 Persistent Context

The following context should persist while the user navigates:

- Tenant
- Environment
- Organization
- Domain
- Team
- Project
- Data product
- Time range
- Perspective
- Pipeline
- Run
- Task
- Dataset

---

## 16. Micro-Frontend Architecture

### 16.1 Recommended Micro-Frontend Modules

| Micro-Frontend | Responsibility |
|---|---|
| Application Shell | Authentication, authorization, routing, tenant, environment, time, and persona context |
| Dashboard | Configurable cards, charts, and operational widgets |
| Pipeline Inventory | Pipeline search, filtering, grouping, and discovery |
| Pipeline Details | Pipeline summary, metadata, ownership, and navigation |
| Run Monitoring | Run inventory, run details, and run comparison |
| Execution Graph | Airflow, dbt, Databricks, and cross-platform execution |
| Lineage | Static, dynamic, run, and column lineage |
| Dataset | Dataset search, ownership, freshness, and producers |
| Logs | Unified log search and correlation |
| Events | Unified operational event timeline |
| Metrics | Reliability, performance, data, and infrastructure metrics |
| Alerts and Incidents | Alerts, incidents, impact, and recovery |
| Service Levels | Objectives, compliance, and violations |
| Coverage | Metadata, log, metric, and lineage coverage |
| Deployments | Environment-specific releases and comparison |
| Administration | Tenant, environment, metadata, namespace, and perspective configuration |

### 16.2 Application Shell Responsibilities

The application shell must provide:

- Authentication
- Authorization context
- Tenant context
- Environment context
- Persona context
- Global navigation
- Global search
- Time-range selection
- Shared design system
- Routing
- Notification framework
- Feature flags
- Error boundaries
- Shared telemetry
- Audit context
- Cross-module communication

### 16.3 Shared Context Contract

All micro-frontends must consume and preserve the following shared context:

| Context | Example |
|---|---|
| Tenant | Finance Division |
| Organization | Enterprise Analytics |
| Environment | Production |
| Time range | Last 24 hours |
| Persona | Data Operations |
| Pipeline | Customer Revenue Pipeline |
| Run | `2026-06-17T01:00:00Z` |
| Task | Trigger Databricks Workflow |
| Dataset | `prod.finance.customer_revenue` |
| Correlation ID | Airflow-to-Databricks execution identifier |
| Workspace | `finance-prod-databricks` |
| Namespace | `finance.revenue` |

### 16.4 Micro-Frontend Failure Isolation

Failure of an optional micro-frontend must not make the whole application unavailable.

Example:

```text
Metrics are temporarily unavailable.

Pipeline status, runs, logs, events, and lineage remain accessible.
```

### 16.5 Customization Levels

| Level | Example |
|---|---|
| Platform | Common navigation, design system, and mandatory security controls |
| Tenant | Tenant modules, metadata, branding, and policies |
| Organization | Domain dashboards and default filters |
| Team | Team pipeline dashboards and ownership filters |
| Persona | Data Ops, ETL, Steward, Platform, or Business view |
| User | Personal saved filters, widget layout, and favourites |

A lower-level configuration must not remove mandatory controls defined at a higher level.

---

## 17. Perspective Configuration

A perspective configuration should define:

- Visible modules
- Module order
- Default landing page
- Default tenant
- Default environment
- Default time range
- Available filters
- Default criticality
- Default table columns
- Graph detail level
- Accessible actions
- Dashboard widgets
- Export permissions
- Native platform links
- Restricted data behaviour

Example:

```yaml
perspective:
  name: data-operations

  defaults:
    environment:
      mode: single
      values:
        - production

    time_range: 24h

    criticality:
      - tier-1
      - tier-2

  modules:
    - dashboard
    - pipelines
    - runs
    - execution-graph
    - logs
    - events
    - metrics
    - alerts
    - incidents
    - lineage

  dashboard:
    mandatory_widgets:
      - failed-production-pipelines
      - active-incidents
      - service-level-breaches
      - downstream-datasets-at-risk

  execution_graph:
    show_remote_jobs: true
    show_critical_path: true
    expand_failed_nodes: true

  lineage:
    default_environment_scope: selected-environment
    default_depth: 2
    show_cross_environment_edges: warning
    show_restricted_nodes: true

  logs:
    allow_download: false
    mask_sensitive_values: true
```

---

## 18. Global Filtering Model

### 18.1 Common Filters

| Filter | Single Select | Multi Select | Persist Across Pages |
|---|---:|---:|---:|
| Tenant | Yes | Optional | Yes |
| Environment | Yes | Yes | Yes |
| Time range | Yes | No | Yes |
| Division | Yes | Yes | Yes |
| Department | Yes | Yes | Yes |
| Domain | Yes | Yes | Yes |
| Team | Yes | Yes | Yes |
| Project | Yes | Yes | Yes |
| Data product | Yes | Yes | Yes |
| Technology | Yes | Yes | Yes |
| Criticality | Yes | Yes | Yes |
| Owner | Yes | Yes | Yes |
| Tags | No | Yes | Yes |
| Namespace | Yes | Yes | Yes |
| Region | Yes | Yes | Yes |
| Workspace | Yes | Yes | Yes |
| Status | Yes | Yes | Page-specific |
| SLO status | Yes | Yes | Page-specific |
| Lineage availability | Yes | Yes | Page-specific |
| Telemetry availability | Yes | Yes | Page-specific |

### 18.2 Filter Dependency

Filters should be context-sensitive.

Examples:

- Selecting a tenant should limit available environments.
- Selecting an environment should limit available workspaces.
- Selecting a workspace should limit available pipelines.
- Selecting a project should limit available owners and data products.
- Selecting a logical pipeline should limit environment comparison options.

### 18.3 Filter Indicators

The UI must display:

- Active filter count
- Applied environment scope
- Applied tenant scope
- Applied time range
- Option to clear individual filters
- Option to reset all filters
- Option to save the current filter set

---

## 19. Global Search

Global search should support:

- Pipeline display name
- Pipeline technical name
- Airflow DAG ID
- Airflow task ID
- dbt job
- dbt model
- dbt source
- Databricks Workflow
- Databricks Job
- Databricks task
- Notebook
- SQL task
- Dataset
- Table
- View
- File
- Tag
- Namespace
- Owner
- Project
- Data product
- Run ID
- Alert ID
- Incident ID

Search must be:

- Tenant-aware
- Environment-aware
- Role-aware
- Metadata-aware

### 19.1 Search Result Presentation

Each result should display:

| Field | Example |
|---|---|
| Name | Customer Revenue Pipeline |
| Type | Airflow DAG |
| Environment | Production |
| Tenant | Finance Division |
| Domain | Revenue Analytics |
| Owner | Revenue Data Engineering |
| Health | Failed |
| Last run | 10 minutes ago |

Search results from different environments must not be merged into one indistinguishable result.

---

## 20. Dashboard Requirements

Dashboards must be composed of independently configurable widgets.

### 20.1 Dashboard Widget Catalogue

| Widget | Description |
|---|---|
| Pipeline health summary | Healthy, degraded, failed, and unknown pipelines |
| Failed pipelines | Failed pipelines for selected environment and time range |
| Delayed pipelines | Pipelines delayed beyond expected schedule |
| Active incidents | Current operational incidents |
| Critical alerts | High and critical open alerts |
| SLO breaches | Pipelines or datasets violating SLOs |
| Freshness breaches | Datasets not updated on time |
| Duration trend | Pipeline duration over time |
| Failure trend | Failure and retry rates |
| Top failure reasons | Aggregated failure categories |
| Recent deployments | Environment-specific deployment activity |
| Downstream assets at risk | Pipelines, datasets, or products impacted |
| Missing lineage | Pipelines with incomplete lineage |
| Missing logs | Pipelines without expected log collection |
| Missing metrics | Pipelines without metric collection |
| Missing owner | Assets without ownership metadata |
| Environment comparison | Health comparison across environments |
| Cross-environment violations | Potential environment policy issues |
| Connector health | Collector and integration availability |
| Metadata ingestion lag | Metadata synchronization delays |

### 20.2 Dashboard Customization

Users must be able to:

- Add widgets
- Remove optional widgets
- Reorder widgets
- Resize supported widgets
- Save a personal dashboard
- Save a team dashboard
- Share a dashboard
- Set a default dashboard
- Export widget data
- Reset to persona default

Administrators must be able to define mandatory widgets that cannot be removed.

---

## 21. Pipeline Inventory

The Pipeline Inventory must support:

- Table view
- Grouped table view
- Card view
- Saved view
- Export

### 21.1 Pipeline Inventory Columns

| Column | Description |
|---|---|
| Health | Current health indicator |
| Pipeline | Display name and technical name |
| Technology | Airflow, dbt, Databricks, or other |
| Environment | Explicit environment label |
| Tenant | Tenant or authorized organizational boundary |
| Organization | Division, department, or domain |
| Team | Responsible delivery team |
| Project | Associated project |
| Data product | Associated data product |
| Owner | Technical owner |
| Criticality | Tier 1, Tier 2, or Tier 3 |
| Current status | Running, healthy, failed, delayed, or unknown |
| Last run | Most recent execution |
| Last successful run | Most recent successful execution |
| Success rate | Success rate for selected time range |
| Average duration | Average run duration |
| SLO status | Compliant, at risk, or breached |
| Input count | Number of input datasets |
| Output count | Number of manufactured datasets |
| Active alerts | Open alert count |
| Lineage status | Complete, partial, static only, or unavailable |
| Telemetry status | Logs, events, and metrics availability |

### 21.2 Pipeline Grouping

Users must be able to group by:

- Environment
- Tenant
- Division
- Department
- Domain
- Team
- Project
- Data product
- Technology
- Owner
- Criticality
- Namespace
- Tag
- Lifecycle

### 21.3 Pipeline Bulk Actions

Depending on authorization, users may:

- Add to saved view
- Add to favourites
- Export metadata
- Assign owner
- Apply tag
- Compare environments
- Open lineage
- Open coverage information

The monitoring UI should not provide pipeline execution control unless separately approved and designed.

---

## 22. Pipeline Details Page

The Pipeline Details page should use tabs rather than separate pages.

### 22.1 Pipeline Header

The header must display:

- Pipeline name
- Logical pipeline ID
- Physical pipeline ID
- Technology
- Environment
- Health
- Owner
- Team
- Project
- Data product
- Criticality
- Last run
- Last successful run
- SLO status
- Active incident
- Environment switcher
- Favourite or watch control
- Native platform link

### 22.2 Pipeline Tabs

| Tab | Main Content |
|---|---|
| Overview | Health, ownership, schedule, SLO, input and output summary |
| Runs | Run history, duration, status, retries, and comparison |
| Execution Graph | DAG, tasks, dbt jobs, Databricks Workflows, and Jobs |
| Data Lineage | Input, intermediate, and manufactured datasets |
| Logs | Pipeline and task logs |
| Events | Execution and operational events |
| Metrics | Reliability, duration, data volume, and compute |
| Alerts and Incidents | Current and historical issues |
| Service Levels | Objectives, compliance, and violating runs |
| Metadata | Organization, owner, tags, namespace, and criticality |
| Deployments | Environment-specific versions and releases |
| Runbook | Recovery, support, and escalation guidance |
| Coverage | Availability of logs, events, metrics, and lineage |

Tabs may be:

- Hidden by persona
- Reordered by perspective
- Restricted by role
- Extended through micro-frontends

---

## 23. Pipeline Overview

The Pipeline Overview should consolidate the following information.

| Area | Information |
|---|---|
| Current health | Healthy, degraded, failed, delayed, or unknown |
| Environment | Explicit environment label |
| Schedule | Cron, event-based, manual, continuous |
| Last run | Most recent execution and status |
| Last success | Most recent successful execution |
| Reliability | Success rate, failure rate, retry rate |
| Duration | Average duration and duration deviation |
| SLO | Target and current compliance |
| Freshness | Output dataset freshness |
| Inputs | Number and summary of input datasets |
| Outputs | Number and summary of manufactured datasets |
| Downstream | Number of downstream pipelines and consumers |
| Ownership | Technical owner, business owner, support team |
| Deployment | Release, commit, deployment time |
| Operations | Runbook and escalation path |
| Coverage | Logs, events, metrics, and lineage availability |

### 23.1 Airflow-Specific Summary

For Airflow pipelines, show:

- DAG ID
- DAG status
- Schedule
- Catchup configuration
- Task count
- Task groups
- Sensors
- External dependencies
- Triggered dbt jobs
- Triggered Databricks Workflows
- Triggered Databricks Jobs
- Dataset-triggered dependencies
- Previous scheduled run
- Next scheduled run

### 23.2 dbt-Specific Summary

For dbt pipelines, show:

- dbt account or project
- Job name
- Environment
- Model count
- Source count
- Test count
- Failed test count
- Run duration
- Manifest version
- Git branch and commit
- Invocation ID

### 23.3 Databricks-Specific Summary

For Databricks pipelines, show:

- Workspace
- Workflow or Job ID
- Task count
- Job cluster or existing cluster
- Notebook count
- SQL task count
- Spark task count
- Schedule
- Run-as identity
- Deployment version

---

## 24. Pipeline Run Inventory

### 24.1 Run List Columns

| Column | Requirement |
|---|---|
| Environment | Mandatory and always visible |
| Run status | Scheduled, queued, running, successful, failed, retrying, cancelled, or blocked |
| Run ID | Unique execution identifier |
| Scheduled start | Planned execution time |
| Actual start | Actual execution start |
| End time | Completion time |
| Duration | Total duration |
| Schedule delay | Difference between planned and actual start |
| Trigger type | Schedule, API, event, upstream pipeline, or manual |
| Retry count | Total retries |
| Deployment version | Release, commit, image, or notebook revision |
| Input count | Datasets observed as input |
| Output count | Datasets manufactured |
| Data volume | Records or bytes processed |
| SLO result | Pass, at risk, or breach |
| Alert count | Alerts related to the run |
| Incident | Associated incident |
| Lineage status | Complete, partial, static only, or unavailable |

### 24.2 Run Statuses

The UI must support:

- Scheduled
- Queued
- Starting
- Running
- Successful
- Failed
- Partially successful
- Retrying
- Cancelled
- Skipped
- Upstream blocked
- Timed out
- Terminated
- Unknown

### 24.3 Run Comparison

Users should be able to compare:

- Two runs in the same environment
- Runs across two environments
- Current run with previous successful run
- Current run with previous failed run
- Runs before and after a deployment

Comparison fields should include:

| Area | Comparison |
|---|---|
| Status | Success, failure, partial success |
| Duration | Total and task-level duration |
| Schedule delay | Planned versus actual start |
| Task graph | Added, removed, changed, or skipped tasks |
| Retry | Retry count and retry location |
| Data volume | Records and bytes |
| Inputs | Datasets consumed |
| Outputs | Datasets manufactured |
| Schema | Observed schema differences |
| Deployment | Version, branch, commit |
| Metrics | Compute, memory, CPU, shuffle |
| Events | Failure and anomaly events |
| Lineage | Expected versus observed relationships |

---

## 25. Run Details

The Run Details page must represent one fixed execution.

The environment is determined by the run and must not be changed independently.

### 25.1 Run Header

The header must display:

- Pipeline name
- Run ID
- Run status
- Environment
- Tenant
- Start time
- End time
- Duration
- Trigger type
- Deployment version
- SLO result
- Active alert count
- Incident status

### 25.2 Run Summary

| Area | Information |
|---|---|
| Task summary | Successful, failed, retried, skipped, blocked |
| Critical path | Critical execution path and duration |
| Input datasets | Datasets actually consumed |
| Intermediate datasets | Datasets created during processing |
| Manufactured datasets | Datasets actually written |
| Missing outputs | Expected outputs not produced |
| Unexpected input | Unexpected datasets read |
| Unexpected output | Unexpected datasets written |
| Data volume | Records and bytes processed |
| Freshness | Output freshness result |
| Lineage coverage | Complete, partial, or missing |
| Telemetry coverage | Logs, events, and metrics availability |
| Impact | Downstream assets at risk |

### 25.3 Unified Run Timeline

The timeline should combine:

- Pipeline scheduled
- Pipeline queued
- Pipeline started
- Task started
- Remote job triggered
- dbt execution started
- Databricks execution started
- Dataset read
- Dataset written
- Retry initiated
- Metric anomaly detected
- Alert generated
- Task failed
- Pipeline failed
- Incident created
- Recovery action
- Pipeline completed

Selecting a timeline event should highlight:

- Related execution node
- Related logs
- Related metrics
- Related lineage relationship
- Related alert or incident

---

## 26. Cross-Platform Execution Graph

The execution graph explains what ran.

Example:

```text
Airflow DAG
├── Validate source availability
├── Trigger dbt job
│   ├── dbt source validation
│   ├── staging model
│   ├── intermediate model
│   └── mart model
├── Trigger Databricks Workflow
│   ├── ingestion notebook
│   ├── transformation notebook
│   └── optimization task
└── Publish completion event
```

### 26.1 Execution Node Types

| Category | Node Types |
|---|---|
| Airflow | DAG, task group, task, sensor, operator |
| dbt | Job, run, source, model, test, snapshot, seed |
| Databricks | Workflow, Job, task, notebook, SQL task, Spark task |
| External | API, Lambda, event, message, another pipeline |
| Control | Trigger, wait, branch, retry, manual approval |
| Dataset | Dataset event, input dependency, output publication |

### 26.2 Execution Edge Types

| Edge | Meaning |
|---|---|
| Executes | Parent execution runs a child task |
| Triggers | A task starts another job or workflow |
| Waits for | A task waits for an event, pipeline, or dataset |
| Depends on | An execution dependency exists |
| Retries | A retry is associated with an execution |
| Branches to | Conditional execution path |
| Produces event | Execution publishes an event |
| Consumes event | Execution starts or continues from an event |
| Calls | A task invokes an API, function, or service |
| Continues after | Execution resumes after a dependency |

### 26.3 Execution Graph Interactions

Users must be able to:

- Expand task groups
- Collapse task groups
- Expand dbt jobs triggered by Airflow
- Expand Databricks Workflows triggered by Airflow
- Show only failed nodes
- Show only retried nodes
- Show only skipped nodes
- Show the critical path
- Display duration on nodes
- Display status on nodes
- Display environment on nodes
- Open logs for a node
- Open metrics for a node
- Open events for a node
- Open datasets read or written by a node
- Open native platform links
- Focus on one execution branch
- Compare execution graphs across environments

### 26.4 Environment Behaviour

Every execution node must:

- Display its environment directly or inherit it visibly from the graph context.
- Belong to the selected run.
- Belong to the run environment.
- Display a warning if it triggers a job in another environment.
- Display a cross-environment edge where applicable.

---

## 27. Lineage Experience

The lineage experience must show both pipeline relationships and data movement.

### 27.1 Lineage Layers

| Layer | Purpose |
|---|---|
| Orchestration lineage | Shows relationships among DAGs, tasks, jobs, workflows, and models |
| Static data lineage | Shows expected input, transformation, and output relationships |
| Dynamic data lineage | Shows runtime-observed data reads and writes |
| Run lineage | Shows input and manufactured datasets for one execution |
| Column lineage | Shows source-to-target column relationships where available |

### 27.2 Combined Lineage Model

```text
Input Datasets
      ↓
Airflow DAG
      ↓
Airflow Task
      ↓
dbt Job or Databricks Workflow
      ↓
Transformation Model, Notebook, SQL, or Spark Task
      ↓
Intermediate Datasets
      ↓
Manufactured Datasets
      ↓
Downstream Pipelines
      ↓
Data Products and Consumers
```

### 27.3 Lineage Perspectives

| Perspective | Default Presentation |
|---|---|
| Business | Data product → producing pipeline → output product → consumer |
| Data Steward | Dataset → transformation → dataset, including ownership and freshness |
| Data Operations | Pipeline, task, execution status, failure, and downstream impact |
| ETL Engineering | DAG, task, model, notebook, query, table, and column |
| Run View | Actual datasets consumed and produced during a selected run |
| Environment View | Same logical lineage compared across environments |

---

## 28. Static and Dynamic Lineage

### 28.1 Static Lineage

Static lineage may be derived from:

- Airflow DAG definitions
- dbt manifest
- dbt catalog
- Parsed SQL
- Databricks Workflow definitions
- Notebook analysis
- Catalog metadata
- Configuration files
- Deployment artifacts
- Manually declared dependencies

Static lineage answers:

- What is the pipeline expected to read?
- What job or workflow is expected to run?
- What dataset is expected to be produced?
- What downstream dependency is expected?

### 28.2 Dynamic Lineage

Dynamic lineage may be derived from:

- OpenLineage events
- Runtime SQL
- Spark execution metadata
- dbt run artifacts
- Airflow execution events
- Databricks system metadata
- Dataset read events
- Dataset write events
- Query history
- Runtime logs

Dynamic lineage answers:

- What was actually read?
- What was actually written?
- Which task produced the dataset?
- Which expected input was not used?
- Which unexpected dataset was accessed?
- Which expected output was not produced?

### 28.3 Static and Dynamic Comparison

| Condition | UI Indicator |
|---|---|
| Expected input not observed | Missing expected input |
| Unexpected input observed | Unexpected runtime input |
| Expected output not produced | Missing manufactured dataset |
| Unexpected output produced | Unexpected manufactured dataset |
| Runtime lineage unavailable | Static lineage only |
| Runtime lineage incomplete | Partial lineage warning |
| Pipeline definition changed | Definition change |
| Dataset location changed | Location change |
| Schema changed | Schema change |
| Environment mismatch | Cross-environment warning |
| Missing lineage event | Telemetry gap |

---

## 29. Lineage Node Design

### 29.1 Pipeline Node

A pipeline node should display:

- Pipeline name
- Technology
- Environment
- Owner
- Team
- Health
- Criticality
- Last run
- SLO status
- Active incident indicator

### 29.2 Dataset Node

A dataset node should display:

- Dataset name
- Dataset type
- Environment
- Catalog
- Schema
- Storage or platform location
- Owner
- Data steward
- Data product
- Freshness
- Last update
- Criticality
- Quality status where available

### 29.3 Execution Node

An execution node should display:

- Task, model, notebook, or job name
- Technology
- Environment
- Status
- Duration
- Retry count
- Start time
- End time

### 29.4 Data Product Node

A data product node should display:

- Data product name
- Environment
- Business owner
- Technical owner
- Health
- Freshness
- Criticality
- Dependent datasets

### 29.5 Restricted Node

A restricted node should display only information permitted by policy.

Example:

```text
Restricted Upstream Asset
Environment: Production
Access: Restricted by tenant policy
```

---

## 30. Lineage Edge Design

Each lineage edge should contain:

| Field | Description |
|---|---|
| Relationship type | Reads, writes, transforms, triggers, or depends on |
| Source | Upstream node |
| Target | Downstream node |
| Source environment | Environment of source node |
| Target environment | Environment of target node |
| Cross-environment | Whether the edge crosses an environment boundary |
| First observed | First discovery time |
| Last observed | Most recent observation |
| Pipeline | Producing or consuming pipeline |
| Task | Responsible task, model, or notebook |
| Run | Associated execution |
| Confidence | Confirmed, derived, parsed, declared, or inferred |
| Lineage source | OpenLineage, dbt, Databricks, parser, or manual |
| Policy status | Allowed, approved exception, warning, or violation |
| Transformation | Summary of transformation where available |
| Data volume | Records or bytes where available |

### 30.1 Lineage Confidence

| Confidence | Meaning |
|---|---|
| Runtime confirmed | Observed during execution |
| Platform derived | Obtained from native platform metadata |
| Parsed | Derived from SQL, code, or configuration |
| Declared | Manually or configuration-defined |
| Inferred | Derived through indirect relationships |
| Incomplete | Partial evidence is available |

Confidence must not be represented by colour alone.

---

## 31. Lineage Filtering and Interaction

### 31.1 Lineage Filters

| Filter | Behaviour |
|---|---|
| Environment | Defaults to selected environment |
| Environment comparison | Enables explicit multi-environment comparison |
| Cross-environment only | Shows only edges crossing environment boundaries |
| Production only | Hides non-production assets |
| Upstream depth | Selects number of upstream levels |
| Downstream depth | Selects number of downstream levels |
| Technology | Airflow, dbt, Databricks, or other |
| Dataset type | Table, view, file, stream, topic, object |
| Organization | Division, department, domain, or team |
| Project | Filters assets by project |
| Data product | Filters lineage by data product |
| Criticality | Filters by Tier 1, Tier 2, or Tier 3 |
| Run | Shows lineage observed for a selected run |
| Confidence | Includes or excludes inferred relationships |
| Status | Shows failed, delayed, or impacted paths |
| Policy status | Allowed, warning, exception, or violation |
| Restricted nodes | Shows or hides restricted placeholders |

### 31.2 Lineage Interactions

Users must be able to:

- Search inside the graph
- Expand one lineage branch
- Collapse one lineage branch
- Select upstream depth
- Select downstream depth
- Group by platform
- Group by environment
- Group by organization
- Group by data product
- Collapse intermediate technical nodes
- Show failed paths
- Show impacted paths
- Show run-specific lineage
- Compare two runs
- Compare two environments
- Open asset detail panel
- Open run detail
- Open logs
- Open metrics
- Open related incidents
- Copy a deep link
- Export authorized lineage data
- Switch to tabular lineage view

---

## 32. Tabular Lineage View

Because lineage graphs may become complex, the UI must provide a tabular alternative.

### 32.1 Lineage Table Columns

| Column | Description |
|---|---|
| Upstream asset | Source pipeline or dataset |
| Upstream environment | Environment of the source |
| Relationship | Reads, writes, transforms, triggers |
| Transformation | Model, task, notebook, or SQL operation |
| Downstream asset | Target pipeline or dataset |
| Downstream environment | Environment of the target |
| Pipeline | Responsible pipeline |
| Run | Associated run where applicable |
| Confidence | Runtime confirmed, parsed, inferred |
| Policy status | Allowed, warning, exception, violation |
| Last observed | Most recent observation |
| Owner | Authorized responsible owner |

The table must support:

- Sorting
- Filtering
- Pagination
- Export
- Saved views
- Cross-environment-only mode
- Run-specific mode

---

## 33. Failure and Blast-Radius Visualization

When a pipeline or task fails, the UI must show:

- Failed pipeline
- Failed task, model, job, or notebook
- Environment
- Inputs successfully read
- Inputs unavailable
- Outputs successfully produced
- Expected outputs not produced
- Downstream pipelines waiting
- Downstream datasets at risk
- Data products at risk
- SLOs at risk
- Business impact
- Technical owner
- Support team
- Active alerts
- Active incident
- Runbook

### 33.1 Blast-Radius Summary

| Impact Area | Information |
|---|---|
| Immediate downstream pipelines | Pipelines directly depending on the failed output |
| Full downstream pipelines | All reachable downstream pipelines |
| Datasets at risk | Datasets not produced or potentially stale |
| Data products at risk | Affected data products |
| Consumers at risk | Authorized consumer summary |
| Production impact | Production assets affected |
| Non-production impact | Development, test, UAT, or staging assets affected |
| SLO impact | Current and predicted SLO breaches |
| Criticality | Tier distribution of impacted assets |
| Freshness impact | Datasets expected to become stale |

### 33.2 Impact Status

Downstream assets should be classified as:

- Blocked
- Delayed
- Running with stale data
- Potentially impacted
- Unaffected
- Unknown

---

## 34. Logs

### 34.1 Supported Log Sources

| Platform | Log Sources |
|---|---|
| Airflow | Scheduler, DAG processor, DAG run, task, sensor, worker |
| dbt | Job, run, model, source, test |
| Databricks | Workflow, Job, task, notebook, SQL |
| Spark | Driver, executor, stage |
| SQL | Query execution and database errors |
| Integration | Collector, metadata ingestion, OpenLineage |
| Infrastructure | Cluster and platform logs where authorized |

### 34.2 Unified Log Viewer Features

The log viewer must support:

- Full-text search
- Environment filter
- Tenant filter
- Workspace filter
- Pipeline filter
- Run filter
- Task filter
- Platform filter
- Severity filter
- Time filter
- Correlation ID
- Error highlighting
- Stack-trace grouping
- Previous and next error navigation
- Timestamp synchronization
- Link to related event
- Link to related metric anomaly
- Link to related execution node
- Link to related lineage node
- Authorized download
- Copy selected lines
- Deep link to a timestamp

### 34.3 Sensitive Log Handling

The platform must support:

- Secret masking
- Password masking
- Token masking
- Connection-string masking
- Query-text restriction
- Parameter-value restriction
- Role-based log access
- Environment-based restrictions
- Configurable retention
- Audit of sensitive log access

---

## 35. Events

### 35.1 Event Categories

| Category | Events |
|---|---|
| Pipeline | Scheduled, queued, started, completed, failed |
| Task | Started, completed, failed, retried, skipped |
| Remote execution | dbt or Databricks triggered, started, completed, failed |
| Dataset | Read, written, unavailable, freshness changed |
| Deployment | Released, promoted, rolled back |
| Reliability | SLO breach, freshness breach |
| Alert | Created, acknowledged, suppressed, resolved |
| Incident | Created, assigned, acknowledged, resolved |
| Lineage | Received, incomplete, rejected, missing |
| Metadata | Owner, tag, namespace, or criticality changed |
| Environment | Deployment promoted or environment mapping changed |

### 35.2 Event View

The event view must support:

- Timeline mode
- Table mode
- Environment filter
- Platform filter
- Event type filter
- Severity filter
- Pipeline filter
- Run filter
- Task filter
- Dataset filter
- Correlation identifier
- Event payload inspection according to authorization
- Links to logs, metrics, lineage, alerts, and incidents

---

## 36. Metrics

### 36.1 Pipeline Metrics

| Metric | Description |
|---|---|
| Run count | Total runs in selected time range |
| Success rate | Percentage of successful runs |
| Failure rate | Percentage of failed runs |
| Retry rate | Percentage of runs or tasks requiring retry |
| Average duration | Mean pipeline duration |
| Duration percentile | P50, P90, P95, P99 duration |
| Queue time | Time spent waiting to execute |
| Schedule delay | Delay from expected start |
| SLO compliance | Percentage of compliant runs |
| Mean time to detect | Average detection time |
| Mean time to acknowledge | Average acknowledgement time |
| Mean time to recover | Average recovery time |

### 36.2 Task Metrics

| Metric | Description |
|---|---|
| Task duration | Execution duration |
| Task success rate | Percentage of successful executions |
| Retry count | Number of retries |
| Queue time | Time waiting to run |
| Failure frequency | Number or rate of failures |
| Critical-path contribution | Contribution to total pipeline duration |

### 36.3 Data Metrics

| Metric | Description |
|---|---|
| Records read | Input records processed |
| Records written | Output records produced |
| Bytes read | Input bytes |
| Bytes written | Output bytes |
| Input freshness | Freshness of source datasets |
| Output freshness | Freshness of manufactured datasets |
| Dataset update delay | Delay from expected update |
| Output availability | Whether expected output exists |

### 36.4 dbt Metrics

| Metric | Description |
|---|---|
| Models executed | Total models in run |
| Models successful | Successful models |
| Models failed | Failed models |
| Tests executed | Total tests |
| Tests failed | Failed tests |
| Model duration | Execution duration by model |
| Source freshness | Source freshness result |
| Rows affected | Rows processed where available |

### 36.5 Databricks and Spark Metrics

| Metric | Description |
|---|---|
| Cluster start time | Time required to start compute |
| Compute duration | Total compute usage duration |
| CPU utilization | Driver or worker CPU |
| Memory utilization | Driver or worker memory |
| Worker utilization | Worker usage |
| Shuffle volume | Shuffle bytes |
| Spill | Disk or memory spill |
| Failed stages | Spark stage failures |
| Executor failures | Failed executors |
| SQL duration | SQL execution duration |

### 36.6 Metric Interactions

Users must be able to:

- Select time range
- Filter by environment
- Compare environments
- Compare deployments
- Compare previous periods
- Overlay deployments
- Overlay incidents
- Overlay failures
- Select anomaly and open related run
- Open metric definition
- Open metric source
- Save chart to dashboard
- Export chart data

---

## 37. Alerts and Incidents

### 37.1 Definitions

| Concept | Definition |
|---|---|
| Alert | A detected technical or reliability condition requiring attention |
| Incident | A managed operational issue that may contain multiple alerts and affected assets |
| Blast radius | The downstream assets potentially affected by a failure |

### 37.2 Alert Details

| Field | Requirement |
|---|---|
| Alert type | Failure, delay, freshness, SLO, missing telemetry, policy violation |
| Environment | Mandatory |
| Severity | Informational, warning, high, critical |
| Pipeline | Related pipeline |
| Run | Related execution |
| Task | Related task, model, job, or notebook |
| Dataset | Related dataset |
| Trigger condition | Rule or condition that raised the alert |
| First detected | Initial detection time |
| Last detected | Most recent detection time |
| State | Open, acknowledged, suppressed, resolved |
| Owner | Assigned team or user |
| Impact | Downstream lineage impact |
| Runbook | Suggested operational response |
| Policy status | Where related to environment policy |

### 37.3 Incident Details

| Field | Requirement |
|---|---|
| Incident title | User-readable incident name |
| Status | Open, investigating, monitoring, resolved |
| Severity | Business and technical severity |
| Environment | One or multiple affected environments |
| Tenant | Affected tenant |
| Pipelines | Affected pipelines |
| Datasets | Affected datasets |
| Data products | Affected products |
| Blast radius | Downstream impact |
| Timeline | Incident activity |
| Assigned team | Responsible team |
| Incident owner | Responsible individual |
| Runbook | Recovery guidance |
| Recovery status | Current recovery stage |
| Post-incident reference | Review or root-cause record |

---

## 38. Service-Level Objectives

The platform should support the following objectives:

- Pipeline completion by a defined time
- Maximum pipeline duration
- Minimum success rate
- Maximum schedule delay
- Dataset freshness target
- Output availability target
- Maximum recovery time
- Maximum number of retries

### 38.1 SLO View

| Field | Description |
|---|---|
| Environment | Environment in which the SLO applies |
| Target | Defined objective |
| Current compliance | Current compliance percentage |
| Historical compliance | Compliance trend |
| Error budget | Remaining error budget where applicable |
| Violating runs | Runs that violated the objective |
| Root-cause category | Failure or delay category |
| Affected outputs | Datasets impacted |
| Downstream impact | Affected pipelines and products |
| Owner | Responsible team |
| Escalation | Escalation path |

Production and non-production SLOs must not be merged unless explicitly requested.

---

## 39. Coverage View

The Coverage page must show whether each pipeline provides:

| Coverage Area | Status |
|---|---|
| Pipeline metadata | Available, partial, missing |
| Organization metadata | Available, partial, missing |
| Ownership metadata | Available, partial, missing |
| Environment metadata | Available, invalid, missing |
| Execution events | Available, partial, missing |
| Logs | Available, partial, missing |
| Metrics | Available, partial, missing |
| Static lineage | Available, partial, missing |
| Dynamic lineage | Available, partial, missing |
| Table lineage | Available, partial, missing |
| Column lineage | Available, partial, missing |
| SLO | Configured or missing |
| Runbook | Available or missing |
| Alert routing | Configured or missing |

Coverage must be filterable by:

- Tenant
- Environment
- Organization
- Team
- Project
- Data product
- Technology
- Criticality
- Owner
- Namespace

---

## 40. Key User Journeys

### 40.1 Investigate a Failed Airflow DAG

| Step | User Action |
|---|---|
| 1 | Data Operations opens the Production dashboard |
| 2 | User selects a failed Tier 1 Airflow DAG |
| 3 | Pipeline Details opens for the failed run |
| 4 | Execution Graph highlights the failed Airflow task |
| 5 | The task is shown as triggering a Databricks Workflow |
| 6 | User expands the Databricks Workflow |
| 7 | A failed notebook task is identified |
| 8 | Logs open at the first relevant error |
| 9 | Metrics show memory pressure before the failure |
| 10 | Run Lineage shows that the expected output was not produced |
| 11 | Blast Radius shows downstream pipelines waiting |
| 12 | User opens the incident and runbook |

### 40.2 Investigate a Failed dbt Model

| Step | User Action |
|---|---|
| 1 | User opens a failed Airflow DAG run |
| 2 | Execution Graph shows the task that triggered dbt |
| 3 | User expands the dbt job |
| 4 | Failed dbt model is highlighted |
| 5 | Upstream sources are displayed |
| 6 | Expected output table is marked as not produced |
| 7 | Downstream models are displayed as impacted |
| 8 | Logs show the database or SQL error |
| 9 | User compares with the previous successful run |
| 10 | Deployment metadata identifies a changed commit |

### 40.3 Investigate a Failed Databricks Task

| Step | User Action |
|---|---|
| 1 | User opens an Airflow task |
| 2 | User expands the triggered Databricks Workflow |
| 3 | Failed notebook, SQL, or Spark task is highlighted |
| 4 | User opens cluster and task metrics |
| 5 | User opens correlated logs |
| 6 | User checks the datasets read and written |
| 7 | Missing output is identified |
| 8 | Downstream impact is displayed |

### 40.4 Understand How a Dataset Was Manufactured

| Step | User Action |
|---|---|
| 1 | Data Steward searches for a dataset |
| 2 | Dataset Details shows the producing pipeline |
| 3 | User opens upstream lineage |
| 4 | Source, intermediate, and output datasets are displayed |
| 5 | Airflow, dbt, and Databricks execution nodes are shown |
| 6 | User selects Production |
| 7 | User selects a specific run |
| 8 | Run Lineage confirms actual inputs and manufactured outputs |
| 9 | Ownership, freshness, and confidence are displayed |

### 40.5 Compare Development and Production

| Step | User Action |
|---|---|
| 1 | ETL engineer selects a logical pipeline |
| 2 | User activates environment comparison |
| 3 | Development and Production are selected |
| 4 | Pipeline structure differences are highlighted |
| 5 | Deployment versions are compared |
| 6 | Input and output lineage differences are shown |
| 7 | Metrics and reliability are compared |
| 8 | User opens changed deployment or source commit |

### 40.6 Detect Environment Leakage

| Step | User Action |
|---|---|
| 1 | Data Steward opens Lineage |
| 2 | User selects `Cross-environment only` |
| 3 | UI displays a Test pipeline writing a Production dataset |
| 4 | Edge is classified as a policy violation |
| 5 | User opens pipeline owner and project |
| 6 | User opens related alert |
| 7 | User exports the authorized relationship details |

### 40.7 Review Lineage Coverage

| Step | User Action |
|---|---|
| 1 | Platform engineer opens Coverage |
| 2 | User selects Production and Tier 1 |
| 3 | UI lists pipelines missing dynamic lineage |
| 4 | User filters by Databricks |
| 5 | User identifies a workspace integration gap |
| 6 | User opens connector health |
| 7 | User views ingestion errors and last successful synchronization |

---

## 41. UI States

Every page and widget must support:

| State | Expected Experience |
|---|---|
| Loading | Skeleton or progress indicator |
| Empty | Explain why no data exists |
| No access | Explain access restriction without exposing details |
| Partial data | State which telemetry is available and unavailable |
| Stale data | Display last synchronization time |
| Error | Display meaningful error and retry option |
| Integration unavailable | Identify affected integration |
| No lineage | Explain why lineage is unavailable |
| No logs | Explain collection, permission, or retention issue |
| No metrics | Explain unavailable metric source |
| No runs | Explain selected environment and time range |
| Unsupported comparison | Explain why environments or runs cannot be compared |

Example partial-lineage message:

```text
Partial Lineage Available

Available:
- Airflow DAG structure
- dbt model lineage
- Table-level static lineage

Unavailable:
- Runtime dataset reads
- Databricks notebook-level lineage
- Column-level lineage

Environment:
- Production
```

---

## 42. Accessibility Requirements

The platform must:

- Support keyboard navigation.
- Support screen readers.
- Provide text labels for all statuses.
- Avoid colour as the only status indicator.
- Provide a tabular alternative for graphs.
- Support zoom and text scaling.
- Preserve focus across micro-frontend navigation.
- Provide accessible tooltips.
- Provide meaningful error messages.
- Provide accessible environment labels.
- Provide accessible graph node and edge descriptions.
- Support high-contrast presentation.

---

## 43. Performance Requirements

Indicative UX performance targets:

| Interaction | Target |
|---|---:|
| Application shell load | Under 3 seconds |
| Dashboard filter update | Under 2 seconds |
| Pipeline search response | Under 2 seconds |
| Pipeline Details summary | Under 3 seconds |
| Run Details summary | Under 3 seconds |
| Initial lineage graph | Under 5 seconds |
| Expand one lineage level | Under 3 seconds |
| Initial log results | Under 3 seconds |
| Environment switch | Under 3 seconds |
| Environment comparison summary | Under 5 seconds |

For large graphs, the UI must use:

- Progressive loading
- Server-side graph traversal
- Depth limits
- Node clustering
- Virtualized rendering
- On-demand expansion
- Pagination
- Graph simplification
- Background aggregation by API services

---

## 44. Audit Requirements

The platform must audit:

| Audited Action | Required |
|---|---:|
| Login and logout | Yes |
| Tenant selection | Yes |
| Environment selection | Yes |
| Environment comparison | Yes |
| Restricted asset access attempt | Yes |
| Log access | Yes |
| Sensitive query access | Yes |
| Metadata modification | Yes |
| Owner modification | Yes |
| Lineage export | Yes |
| Log export | Yes |
| Dashboard sharing | Yes |
| Incident update | Yes |
| Perspective configuration | Yes |
| Tenant configuration | Yes |
| Environment configuration | Yes |
| Policy configuration | Yes |
| Cross-environment exception update | Yes |

---

## 45. Recommended MVP

| MVP Capability | Included |
|---|---:|
| Tenant-aware application shell | Yes |
| Explicit environment model | Yes |
| Global environment selector | Yes |
| Environment filtering across all modules | Yes |
| Logical pipeline grouping across environments | Yes |
| Pipeline inventory | Yes |
| Airflow DAG and task monitoring | Yes |
| Correlation with dbt jobs | Yes |
| Correlation with Databricks Workflows and Jobs | Yes |
| Pipeline Details | Yes |
| Run Details | Yes |
| Cross-platform execution graph | Yes |
| Unified logs | Yes |
| Unified events | Yes |
| Core pipeline metrics | Yes |
| Static table-level lineage | Yes |
| Dynamic lineage where available | Yes |
| Run-specific lineage | Yes |
| Input and manufactured dataset view | Yes |
| Cross-environment lineage identification | Yes |
| Failure blast-radius view | Yes |
| Data Operations perspective | Yes |
| ETL Engineering perspective | Yes |
| Data Steward perspective | Yes |
| Configurable dashboards | Yes |
| Coverage dashboard | Yes |
| Tabular lineage view | Yes |

---

## 46. Acceptance Criteria

### 46.1 Tenancy

| Acceptance Criterion | Expected Result |
|---|---|
| Unauthorized assets | Users cannot discover unauthorized pipeline or dataset names |
| Dashboard isolation | Counts include only authorized assets |
| Log isolation | Unauthorized logs cannot be accessed |
| Metric isolation | Aggregated metrics do not reveal unauthorized asset information |
| Lineage isolation | Restricted nodes follow configured visibility policy |
| Export isolation | Exports contain only authorized information |

### 46.2 Environment

| Acceptance Criterion | Expected Result |
|---|---|
| Explicit environment | Every pipeline, run, dataset, alert, incident, and deployment displays environment |
| Global selector | Environment selector is available in the application header |
| Persistent context | Environment persists across compatible modules |
| No silent fallback | Empty environment results do not fall back to another environment |
| Run environment | Run Details environment is fixed according to the run |
| Search environment | Search results include environment |
| Saved environment | Saved views retain environment scope |
| Export environment | Exported output states environment scope |

### 46.3 Environment Filtering

| Acceptance Criterion | Expected Result |
|---|---|
| Dashboard | Widgets recalculate using selected environment |
| Inventory | Pipelines can be filtered and grouped by environment |
| Runs | Run list displays only selected environments |
| Logs | Logs are filtered by environment and run |
| Events | Events are filtered by environment |
| Metrics | Metrics can be filtered and compared by environment |
| Lineage | Lineage defaults to selected environment |
| Alerts | Alerts can be separated by production and non-production |
| Incidents | Affected environments are explicitly displayed |
| SLO | Production and non-production objectives are separated |
| Coverage | Coverage is filterable by environment |

### 46.4 Cross-Environment Comparison

| Acceptance Criterion | Expected Result |
|---|---|
| Logical pipeline | Same logical pipeline can be compared across environments |
| Structure | Task and job differences are highlighted |
| Deployment | Version and commit differences are displayed |
| Lineage | Input and output differences are displayed |
| Metrics | Runtime and reliability differences are displayed |
| No ambiguity | Environment labels remain visible throughout comparison |

### 46.5 Cross-Environment Lineage

| Acceptance Criterion | Expected Result |
|---|---|
| Edge identification | Cross-environment edges are clearly marked |
| Filtering | Users can show only cross-environment relationships |
| Production leakage | Production-to-non-production dependencies are identifiable |
| Non-production writes | Non-production writes into production are identifiable |
| Policy status | Allowed, exception, warning, violation, or unknown is displayed |
| Environment labels | Source and target environments are visible |

### 46.6 Pipeline Monitoring

| Acceptance Criterion | Expected Result |
|---|---|
| Airflow monitoring | DAG runs and task runs are visible |
| dbt correlation | Airflow tasks can be linked to dbt executions |
| Databricks correlation | Airflow tasks can be linked to Databricks executions |
| Remote expansion | Triggered jobs can be expanded in execution graph |
| Run comparison | Runs can be compared in the same or different environments |

### 46.7 Logs, Events, and Metrics

| Acceptance Criterion | Expected Result |
|---|---|
| Log correlation | Logs correlate to pipeline, run, task, and environment |
| Event timeline | Events appear in a unified timeline |
| Metric correlation | Metric anomalies link to related runs |
| Synchronized context | Selecting a node filters logs, events, and metrics |
| Sensitive handling | Secrets and restricted values are masked |

### 46.8 Lineage

| Acceptance Criterion | Expected Result |
|---|---|
| Inputs | Users can see input datasets |
| Intermediate outputs | Users can see intermediate datasets |
| Manufactured outputs | Users can see manufactured datasets |
| Static versus dynamic | UI distinguishes expected and observed lineage |
| Run lineage | Users can view actual data relationships for a run |
| Failure impact | Missing outputs and downstream impact are visible |
| Confidence | Lineage source and confidence are displayed |
| Tabular view | Lineage is available in an accessible table |

### 46.9 Personas

| Acceptance Criterion | Expected Result |
|---|---|
| Data Operations | Operational and failure-focused dashboard |
| ETL Engineering | Detailed task, log, metric, deployment, and lineage view |
| Data Steward | Dataset, ownership, freshness, and lineage-focused view |
| Platform Engineering | Connector, coverage, and ingestion health view |
| Business Owner | Simplified data-product health and impact view |

### 46.10 Micro-Frontends

| Acceptance Criterion | Expected Result |
|---|---|
| Independent deployment | Modules can be deployed independently |
| Shared context | Tenant, environment, time, pipeline, run, and task context are synchronized |
| Shared design system | Modules use common components and design tokens |
| Persona configuration | Module visibility and order can be configured |
| Failure isolation | Failure of one optional module does not disable the full platform |

---

## 47. Future Releases

| Release | Potential Capabilities |
|---|---|
| Release 2 | Column-level lineage, advanced SLOs, environment comparison, incident integration, saved lineage views |
| Release 3 | Change-impact simulation, deployment-impact analysis, lineage anomaly detection, root-cause recommendations |
| Release 4 | Cost and utilization correlation, pipeline risk scoring, tenant-specific plugins, predictive failures |

---

## 48. Final UX Rule

Environment must be part of every asset identity and every operational context.

The platform must never treat environment as only a visual filter.

The following must always include an explicit environment:

- Pipeline
- Pipeline run
- Task execution
- dbt job and model execution
- Databricks Workflow and Job execution
- Dataset
- Log
- Event
- Metric
- Alert
- Incident
- Service-level objective
- Deployment
- Lineage node
- Lineage edge
- Saved view
- Export

This prevents development, test, UAT, staging, and production assets from being unintentionally mixed in monitoring, troubleshooting, reporting, or lineage analysis.
````

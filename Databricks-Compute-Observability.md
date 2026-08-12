# Databricks Least-Privilege Platform Observability Access Request

## 1. Objective

Enable the Platform team to independently perform **Databricks consumption, cost, compute utilization, workload performance, capacity, and storage analysis** across:

- Classic All-Purpose Compute
- Classic Job Compute
- Serverless Compute
- SQL Warehouses
- Jobs / Workflows
- Unity Catalog Storage / Volumes

The requested access is strictly **read-only / observability-only**.

The team does **not** require Workspace Admin, Account Admin, Metastore Admin, resource provisioning, modification, termination, or permission-management capabilities.

---

## 2. Minimum Required Access

| Priority | Area | Object / Securable | Privilege | Purpose |
|---|---|---|---|---|
| **Must** | Workspace | Target workspace | Workspace access | Navigate workspace and approved observability capabilities |
| **Must** | Query Compute | Existing shared SQL Warehouse | `CAN USE` | Execute observability/system-table queries |
| **Must** | System Catalog | `system` | `USE CATALOG` | Access approved Databricks system tables |
| **Must** | Billing | `system.billing` | `USE SCHEMA` | Access billing telemetry |
| **Must** | Usage | `system.billing.usage` | `SELECT` | DBU consumption, SKU, workspace, workload, resource and serverless usage analysis |
| **Must** | Pricing | `system.billing.list_prices` | `SELECT` | Estimate Databricks cost using list pricing |
| **Must** | Classic Compute | `system.compute` | `USE SCHEMA` | Access classic compute telemetry |
| **Must** | Cluster Inventory | `system.compute.clusters` | `SELECT` | Cluster configuration and lifecycle analysis |
| **Must** | Utilization | `system.compute.node_timeline` | `SELECT` | CPU/memory utilization and rightsizing analysis |
| **Must** | Compute Events | `system.compute.instance_events` | `SELECT` | Analyze compute startup/termination/events |
| **Recommended** | Node Types | `system.compute.node_types` | `SELECT` | Understand underlying compute capacity |
| **Recommended** | Instance Pools | `system.compute.instance_pools` | `SELECT` | Pool inventory/configuration analysis |
| **Must** | Query Performance | `system.query` | `USE SCHEMA` | Access query telemetry |
| **Must** | Query History | `system.query.history` | `SELECT` | Analyze SQL/serverless query performance and workload behavior |
| **Recommended** | Jobs | Relevant job/workflow system tables | `USE SCHEMA` + `SELECT` | Correlate jobs/runs with compute and billing consumption |
| **Conditional** | Catalog Discovery | Approved business catalogs | `BROWSE` | Discover storage/volume metadata without accessing data |
| **Conditional** | Volume Access | Approved volumes | `USE CATALOG`, `USE SCHEMA`, `READ VOLUME` | Inspect/list files only where storage analysis requires it |

**Preference:** Grant `SELECT` at the individual table level wherever practical rather than broad `SELECT ON SCHEMA`, to maintain least privilege.

---

# 3. Coverage by Compute Type

## A. Classic Databricks Compute

Includes All-Purpose clusters, classic Job Compute and other applicable classic compute.

| Requirement | Source |
|---|---|
| Cluster inventory/configuration | `system.compute.clusters` |
| Node type/capacity | `system.compute.node_types` |
| CPU utilization | `system.compute.node_timeline` |
| Memory utilization | `system.compute.node_timeline` |
| Compute events | `system.compute.instance_events` |
| Instance pools | `system.compute.instance_pools` |
| DBU consumption | `system.billing.usage` |
| Databricks list-price estimate | `system.billing.list_prices` |
| Query performance | `system.query.history`, where applicable |
| Underlying AWS infrastructure cost | AWS FinOps / CUR / Apptio |

### Important

For classic compute, the complete cost picture potentially spans:

**Databricks DBU Consumption + AWS Infrastructure Cost + Enterprise Discounts**

Therefore, Databricks billing data alone should not be considered the final enterprise cost.

---

# 4. Serverless Compute

Serverless infrastructure is Databricks-managed and therefore does not expose the same underlying EC2/node telemetry available for classic clusters.

| Requirement | Source |
|---|---|
| Serverless DBU consumption | `system.billing.usage` |
| SKU | `system.billing.usage` |
| Workspace attribution | `system.billing.usage` |
| Workload/resource attribution | `system.billing.usage` |
| Job/notebook attribution where populated | `system.billing.usage` |
| Project/custom-tag attribution where configured | Billing usage metadata / custom tags |
| List-price cost estimate | `system.billing.list_prices` |
| Query performance | `system.query.history` |
| CPU/node utilization | Not exposed in the same manner as classic compute |
| EC2 instance utilization | Not applicable to customer-managed AWS infrastructure |

Therefore, serverless optimization should focus more heavily on:

**Consumption + Workload + Query Performance + Attribution + Cost**

rather than EC2/node-level infrastructure optimization.

---

# 5. SQL Warehouse Observability

SQL Warehouses should be treated separately from classic clusters.

Required capabilities should allow analysis of:

| Analysis | Required Visibility |
|---|---|
| Warehouse consumption | Billing system tables |
| DBU trend | `system.billing.usage` |
| Cost estimation | Billing + list prices |
| Query history | `system.query.history` |
| Query duration | Query history |
| Execution trends | Query history |
| User/workload attribution | Query/billing telemetry |
| Performance optimization | Query telemetry |
| Warehouse utilization | Relevant SQL warehouse/system telemetry where available |

No permission to **create, resize, stop, start, configure or delete SQL Warehouses** is required.

---

# 6. Jobs / Workflows

Job/workflow telemetry is required to answer questions such as:

- Which jobs are driving compute consumption?
- Which jobs are driving DBU spend?
- Which jobs run most frequently?
- Which workloads have long execution times?
- Which jobs appear inefficient?
- Which workloads could potentially move to different compute configurations?
- Which project/CI owns the workload?

Access should therefore be granted to the relevant **read-only Jobs/Workflow system tables**, together with billing and compute telemetry.

---

# 7. Storage & Volume Observability

Storage requirements should be separated into **metadata visibility** and **data access**.

### Level 1 – Preferred

For storage inventory and discovery:

`BROWSE`

on approved catalogs where appropriate.

This should be preferred where the requirement is only to understand available objects/metadata.

### Level 2 – Only Where Required

Where actual volume/file inspection is necessary:

`USE CATALOG`  
`USE SCHEMA`  
`READ VOLUME`

on specifically approved volumes.

No write access is required.

The objective is to eventually analyse:

**Storage Consumption → Growth Trend → Ownership → Cost → Optimization**

Where actual cloud-storage spend is required, Databricks telemetry may need to be correlated with the corresponding **AWS S3 / FinOps / Apptio cost data**.

---

# 8. Explicitly NOT Requested

The Platform team does **not** require:

- Account Admin
- Workspace Admin
- Metastore Admin
- `MANAGE`
- `OWNERSHIP`
- `MODIFY`
- Cluster creation
- Cluster modification
- Cluster termination
- Cluster policy management
- SQL Warehouse creation/modification
- Permission management
- `WRITE VOLUME`
- `CREATE VOLUME`
- `CREATE EXTERNAL VOLUME`
- Storage Credential management
- External Location administration
- Access to underlying business/application data unless separately approved

---

# 9. Recommended Group

Create a dedicated group such as:

`grp-databricks-platform-observability`

and grant all approved observability permissions to this group instead of individual users.

This provides:

- Centralized access governance
- Easy onboarding/offboarding
- Auditability
- Consistent least-privilege implementation
- Separation between platform administration and platform observability

---

# 10. Alternative – Curated Observability Layer

If direct access to account-level system tables is considered too broad, the preferred alternative would be for the Databricks administration team to expose governed views:

```text
platform_observability
│
├── billing_usage
├── dbu_consumption
├── classic_compute_inventory
├── cluster_utilization
├── serverless_consumption
├── sql_query_performance
├── job_consumption
├── storage_usage
├── workspace_usage
└── cost_allocation
```

The Platform team would then require only:

`USE CATALOG`  
`USE SCHEMA`  
`SELECT`

on these approved views.

This provides an additional security boundary while still enabling the required platform observability.

---

# 11. Target Observability Model

```text
                   DATABRICKS
                       │
        ┌──────────────┼──────────────┐
        ▼              ▼              ▼
   Billing Data   Compute Data    Query/Job Data
        │              │              │
        └──────────────┼──────────────┘
                       │
                       ▼
              Platform Observability
                       │
          ┌────────────┼────────────┐
          ▼            ▼            ▼
     Consumption   Performance   Capacity
          │            │            │
          └────────────┼────────────┘
                       ▼
                  Cost Analysis
                       │
                       +
                       │
               AWS FinOps / Apptio
                       │
                       ▼
          End-to-End Cost Visibility
                       │
                       ▼
                Optimization
```

---

# 12. Expected Business Outcome

The proposed access enables the Platform team to answer four fundamental questions:

**1. What are we consuming?**  
DBUs, compute, SQL, serverless, jobs and storage.

**2. Who is consuming it?**  
Workspace, workload, user/service principal, project/CI and tags where available.

**3. Is it being used efficiently?**  
Cluster utilization, workload performance, query performance and execution patterns.

**4. What is it costing us?**  
Databricks consumption combined, where required, with AWS/FinOps/Apptio data.

This establishes the foundation for:

**Visibility → Attribution → Optimization → Governance**

## Security Principle

> **Observability without Administration**

The Platform team should be able to **observe, analyze, identify trends and recommend optimization actions**, while having no capability to **provision, modify, delete or administer Databricks resources**.
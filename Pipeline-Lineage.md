<html>
<body>
<!--StartFragment--><html><head></head><body><h1>Pipeline Monitoring and Lineage Platform</h1><h2>UX/UI Functional Specification</h2><h2>1. Purpose and Scope</h2><p>The platform provides a unified user experience for monitoring, troubleshooting, and understanding pipelines across Airflow, dbt, and Databricks.</p><p>Airflow is treated as the primary orchestration layer where an Airflow DAG may trigger:</p><ul><li><p>dbt Cloud jobs or dbt Core executions</p></li><li><p>Databricks Workflows</p></li><li><p>Databricks Jobs</p></li><li><p>Databricks notebooks</p></li><li><p>SQL or Spark processing</p></li><li><p>Other Airflow DAGs</p></li><li><p>External systems and event-based processes</p></li></ul><p>The platform must connect:</p><pre><code class="language-text">Pipeline Execution
        +
Operational Telemetry
        +
Data Lineage
        =
End-to-End Pipeline Observability
</code></pre>
Capability | Scope
-- | --
Pipeline inventory | Airflow DAGs, dbt jobs, dbt models, Databricks Workflows and Jobs
Run monitoring | Pipeline runs, task runs, retries, failures, delays and duration
Cross-platform correlation | Correlate an Airflow DAG run with the dbt or Databricks execution it triggered
Logs | Airflow, dbt, Databricks, Spark, SQL and integration logs
Events | Execution, deployment, alert, incident and data-access events
Metrics | Reliability, duration, freshness, compute, volume and service-level metrics
Execution lineage | DAG-to-task-to-dbt/Databricks execution relationships
Data lineage | Input, intermediate and manufactured datasets
Run lineage | Datasets actually consumed and produced during one execution
Tenancy | Users see only authorized pipelines, datasets and telemetry
Organization metadata | Division, department, domain, team, project, owner and data product
Environments | Development, test, UAT, staging and production
Persona views | Data Operations, ETL Engineering, Data Steward, Platform Engineering and Business Owner
UI architecture | Modular micro-frontend architecture with configurable perspectives

</body></html><!--EndFragment-->
</body>
</html>
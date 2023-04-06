# Table of Contents

- [Data Sources](#data-sources)
    - [Data Source Name](#data-source-name)
      - [Data Structure Description](#data-structure-description)
      - [Data Source Selection Reason](#data-source-selection-reason)
      - [Data Volume](#data-volume)
      - [Data Model](#data-model)
      - [Data Source Security and Compliance](#data-source-security-and-compliance)
      - [Data Quality Challenges](#data-quality-Challenges)
        - [Non Functional Quality Issues](#non-functional-quality-issues)
        - [Functional Quality Issues](#functional-quality-issues)
- [Target Data Management and Success Criteria](#target-data-management-and-success-criteria)
    - [Target Data Models](#target-data-models)
        - [Conceptual Data Model](#conceptual-data-model)
        - [Logical Data Model](#logical-data-model)
        - [Physical Data Model](#physical-data-model)
    - [Data Management](#data-management)
        - [Data Storage](#data-storage)
        - [Data Privacy Security & Compliance](#data-privacy-security--compliance)
            - [Data Access Control](#data-access-control)
                - [Data Owners](#data-owners)
                - [Data Access Groups and Roles](#data-access-groups-and-roles)
                    - [Groups](#groups)
                    - [Roles](#roles)
                - [Data Access Request Workflow](#data-access-request-workflow)
            - [Data Usage Restrictions](#data-usage-restrictions)
        - [Data Lifecycle Policies](#data-lifecycle-policies)
            - [Data Retention](#data-retention)
            - [Data Archiving](#data-archiving)
            - [Data Retiring](#data-retiring)
    - [Data Model Success Metrics Comparative Estimates](#data-model-success-metrics-comparative-estimates)
        - [Data Model Users](#data-model-users)
        - [Data Model Usage Frequency](#data-model-usage-frequency)
        - [Analytics Turnaround Time](#analytics-turnaround-time)
        - [Operational Efficiency](#operational-efficiency)
    - [Data Integration and Interoperability](#data-integration-and-interoperability)
    - [Service/Product Level Agreement](#service/product-level-agreement)
        - [Availability](#availability)
        - [Durability](#durability)
        - [Security and Compliance](#security-and-compliance)
        - [Usage Plan Policy and Quota](#usage-plan-policy-and-quota)
- [Dependency Management Roadmap](#dependency-management-roadmap)
- [Data Extraction Load and Transformation](#data-extraction-load-and-transformation)
    - [Data ELT Overview Flow Diagram](#data-elt-overview-flow-diagram)
    - [Data ELT Stages](#data-elt-stages)
        - [ELT Job Description](#elt-job-description)
          - [ELT Job Objective](#elt-job-objective)
          - [ELT Job Conceptual Design](#elt-job-conceptual-design)
          - [ELT Job Technical Design](#elt-job-technical-design)
              - [Job Infrastructure](#job-infrastructure)
          - [Data Validation](#data-validation)
             - [In and Out Data Set Quality Indicators](#in-and-out-data-set-quality-indicators)
             - [Data Validation Rules](#data-validation-rules)
          - [Fault Tolerance and Recovery](#fault-tolerance-and-recovery)
          - [Testing](#testing)
             - [Unit Testing](#unit-testing)
                - [Test Scenarios](#test-scenarios)
                    - [Test Scenario Name](test-scenario-name)
                        - [Test Data](#test-data)
                        - [Success Criteria](#success-criteria)
                - [Test Execution and Reporting](#test-execution-and-reporting)
- [Data Pipeline Integration Testing](#data-pipeline-integration-testing)
    - [Data Integrity and Consistency Testing](#data-integrity-and-consistency-testing)
        - [Test Scenarios](#test-scenarios)
            - [Test Scenario Name](test-scenario-name)
                - [Test Data](#test-data)
                - [Success Criteria](#success-criteria)
        - [Test Execution and Reporting](#test-execution-and-reporting)
    - [Performance Testing](#performance-testing)
        - [Stress Testing](#stress-testing)
        - [Latency Testing](#latency-testing)
- [Data Pipeline Cost Analysis](#data-pipeline-cost-analysis)  
- [Data Engineering Monitoring and Reporting](#data-engineering-monitoring-and-reporting)
    - [Data Quality Monitoring and Reporting](#data-quality-monitoring-and-reporting)
        - [Data Consistency and Integrity](#data-consistency-and-integrity)
    - [Data Accessibility Monitoring and Reporting](#data-accessibility-monitoring-and-reporting)
        - [Audit Logs](#audit-logs)
        - [Data Availability](#data-availability)
    - [Data Pipeline Monitoring](#data-pipeline-monitoring)
        - [Data Pipeline Stages Validation Monitoring and Reporting](#data-pipeline-stages-validation-monitoring-and-reporting)
    - [Infrastructure Monitoring](#infrastructure-monitoring)
    - [Data Model Usage Monitoring and Reporting](#Ddata-model-usage-monitoring-and-reporting)
    - [Data Engineering Troubleshooting](#data-engineering-troubleshooting)
        - [Troubleshooting Documentation](#troubleshooting-documentation)
        - [FAQs](#faqs)
- [Responsibility Matrix](#responsibility-matrix)
    - [Application Owners](#application-owners)
    - [Monitoring and Reporting](#monitoring-and-reporting)
    - [Bug Fixing](#bug-fixing)
    - [Change Request](#change-request)
- [Supporting Documents](#supporting-documents)
- [Appendices](#appendices)
- [Glossary](#glossary)

## Data Sources
---
### Data Source Name

| Data Source Characteristics | Value | Description |
| ------ | ------ | ----- |
| Data Access Type | Public/Proprietary/Business Use/Confidential/Sensitive | |
| Data Source Type | Remote Files System/Relational Database/Data Warehouse/Object Store | |
| Data Structure Type | Structured/Semi-Structured/Unstructured | |
| Data Flow Type | Streaming/Scheduled/Event/Adhoc | |
| Data Acquisition Method | Service Now Request/Remote File System Access/Data Share | |
|Data Owner| | |

#### Data Source Selection Reason

TODO


#### Data Structure Description

| Data Structure Characteristics | Value | Description |
|---|---|---|
|Data Structure Type| File/Object/Table or View ||
|Data Model Type|Relational/Entity Relationship/Semi Structured/Object Based/Network/Hierarchical||

#### Data Model

TODO

#### Data Source Security and Compliance

- Data Protection

|Security and Compliance Type|Yes/No|Remark|
|---|---|---|
|Access Control|Yes/No|<Explain the roles, policies and ow to raise ticket to get access>|
|Encrypted|Yes/No|<Explain how to access the decryption key>|
|Firewall|Yes/No|<Explain the proxy settings needed to access the data>|

- Data Compliance with regulations

|Security and Compliance Type|Yes/No|Remark|
|---|---|---|
|Health Insurance Portability and Accountability Act(HIPAA)|Yes/No||
|GDPR PII|Yes/No||
|GDPR PSI|Yes/No||

- Data retention and destruction policy

TODO

- Third party data usage restriction

TODO

#### Data Quality Challenges

- Non Functional Quality Issues

TODO

- Functional Quality Issues

TODO

## Target Data Models
---

TODO


## Data Extraction Load and Transformation
---

TODO


### Data ELT Jobs

TODO

#### ELT Job Description

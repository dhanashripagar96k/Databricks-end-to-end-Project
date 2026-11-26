# Restaurant Analytics Lakehouse: Project Folder

![Project architecture](diagrams/project_architecture.png)

Full documentation (architecture, data model, setup steps) is in the [root README](../../README.md).

| Folder / file | What it contains |
|---|---|
| [`00_synthetic_data/`](00_synthetic_data) | Python generators for source data, Event Hub producer, Azure SQL DDL + CDC setup |
| [`01_pipelines/`](01_pipelines) | Spark Declarative Pipelines: Event Hub → Bronze, Bronze → Silver → Gold |
| [`commands_used.md`](commands_used.md) | Databricks CLI, CDC test statements, pipeline event-log queries |
| [`dashboard_metrics.md`](dashboard_metrics.md) | KPIs and visuals built in Databricks SQL dashboards |

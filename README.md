# CapitalEdge Market Analytics Pipeline

## Pipeline Architecture
Below is the Apache Airflow DAG representing the data flow for the CapitalEdge marketplace platform.

![CapitalEdge Pipeline DAG](pipeline_dag_visual.png)

## Workflow Overview
*   **Extract All Bronze:** Fetches raw data from the market APIs.
*   **Transform to Silver:** Cleanses and structures the raw data.
*   **Build Gold Fact Table:** Aggregates data into business-ready tables.
*   **Load to Postgres:** Persists the final analytical layers to the database.

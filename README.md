# Workflow Orchestration

In this repository, you will explore how to orchestrate a workflow using [Prefect](https://docs.prefect.io/).
Workflow orchestration is the process of automating the flow of data, tasks, and/or events across systems and services.
You will orchestrate both an ETL and an ELT workflow.

## Learning Path

- [01 - Intro to Prefect](01-intro-to-prefect/01-intro-to-prefect.md): Set up a local Prefect server, learn the basics of flows, tasks, subflows, parameter validation and concurrency, and run the first Prefect examples.
- [02 - ETL pipeline](02-etl-prefect/02-data-pipeline-prefect.md): Build and orchestrate an ETL pipeline with Prefect, PostgreSQL, and a shared SQLAlchemy block, then register and serve the workflow as a scheduled deployment.
- [03 - ELT pipeline with dbt](03-elt-pipeline-with-dbt/03-elt-pipeline-with-dbt.md): Build an ELT pipeline that loads raw taxi data with Prefect, runs dbt transformations on PostgreSQL, and serves the end-to-end workflow through a Prefect deployment.

## Local Data Services

This repository includes a Docker-based PostgreSQL setup for the ETL and ELT chapters. You will run `docker compose up -d` from the project root to start the local database used in [02-data-pipeline-prefect.md](02-etl-prefect/02-data-pipeline-prefect.md) and [03-elt-pipeline-with-dbt.md](03-elt-pipeline-with-dbt/03-elt-pipeline-with-dbt.md).

## Environment

Please make sure you **use this repository as a template** and set up a new virtual environment. You can use the following commands:

### **`macOS`**

```bash
  pyenv local 3.11.3
  python -m venv .venv
  source .venv/bin/activate
  python -m pip install --upgrade pip
  python -m pip install -r requirements.txt
  ```

### **`Windows`**

 For `PowerShell` CLI:

  ```PowerShell
  pyenv local 3.11.3
  python -m venv .venv
  .venv\Scripts\Activate.ps1
  python -m pip install --upgrade pip
  python -m pip install -r requirements.txt
  ```

  For `Git-Bash` CLI:

  ```bash
  pyenv local 3.11.3
  python -m venv .venv
  source .venv/Scripts/activate
  python -m pip install --upgrade pip
  python -m pip install -r requirements.txt
  ```

The [requirements.txt](requirements.txt) file contains the libraries and dependencies needed to run the examples and chapter workflows in this repository.

## Setup

You will need **Docker Desktop** installed and running on your machine. If you do not have it installed, please follow the [installation instructions](https://docs.docker.com/get-docker/).

## Learning Objectives

By the end of this repository, you should be able to:

- Explain what workflow orchestration is and when to use Prefect.
- Define flows, tasks and subflows in Python and understand how Prefect tracks them.
- Run a local Prefect server and inspect flow runs in the UI.
- Validate flow parameters and understand the difference between strict validation and Pydantic-based coercion.
- Build and run an ETL pipeline that extracts data, transforms it, and loads it into PostgreSQL.
- Create and use a shared Prefect `SqlAlchemyConnector` block for local workflows.
- Register Prefect deployments and understand how scheduled and manual runs behave.
- Build an ELT pipeline where Prefect loads raw data and dbt handles warehouse transformations.
- Run dbt models against PostgreSQL as part of a Prefect-orchestrated workflow.

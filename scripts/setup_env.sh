#!/usr/bin/env bash

# Project directory
export PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Airflow configuration
export AIRFLOW_HOME="$PROJECT_DIR/airflow"
export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"

# DAG configuration
export AIRFLOW__CORE__DAGS_FOLDER="$PROJECT_DIR/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

# Airflow metadata database
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"

# Java configuration
export JAVA_HOME="$PROJECT_DIR/java/temurin-17"
export PATH="$JAVA_HOME/bin:$PATH"

# Activate Python virtual environment
source "$PROJECT_DIR/.venv-airflow/bin/activate"

# Java configuration
export JAVA_HOME="$PROJECT_DIR/java/temurin-17"
export PATH="$JAVA_HOME/bin:$PATH"

# Spark Python interpreter
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"

# PostgreSQL configuration
export DB_HOST="127.0.0.1"
export DB_PORT="5432"
export DB_NAME="pipeline_db"
export DB_USER="pipeline_user"

echo "Environment configured successfully"

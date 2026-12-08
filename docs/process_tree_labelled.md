# Linux Process Tree Analysis

## Capture Details

- Capture date: 8 December 2026
- Batch date: 2026-12-08
- Airflow executor: LocalExecutor
- Spark master: local[2]
- Hold duration: 120 seconds
- Tool: pstree -aps 180318

## Labelled Process Tree

systemd (1) - Linux system initialization
  systemd (3029) - User session manager
    ptyxis (71559) - Terminal application
      ptyxis-agent (71567) - Terminal session agent
        bash (103580) - User terminal shell
          airflow (179225) - Airflow parent process
            airflow (179229) - Airflow child process
              airflow worker (179245) - Task worker
                airflow worker (179760) - Child task process
                  bash (179787) - Executes run_pipeline.sh
                    java (180242) - Spark JVM
                      python (180318) - Runs transform_data.py
                        {python} (180320) - Python thread
                        {python} (180357) - Python thread

## Execution Workflow

Airflow launches the BashOperator task.
The task executes run_pipeline.sh.
The shell script invokes spark-submit.
Spark starts the JVM and launches the Python application.

## Java and Python Communication

PySpark uses Py4J as a communication bridge between
Python and the Spark JVM. Python defines DataFrame
operations, while the JVM handles query planning,
scheduling and execution.

## Local Execution

The local[2] configuration provides two concurrent
Spark task execution slots on the local machine.

The Python threads shown in braces are not separate
processes or Spark executor task slots.

## Observation

The captured Airflow command arguments are truncated.
Therefore, the exact internal roles of the two Airflow
parent processes cannot be independently confirmed
from this capture alone.

The original captured evidence is available in
docs/process_tree.txt.

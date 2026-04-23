@echo off
setlocal

REM Example wrapper for running scalability experiments inside spark-master container.
REM Copy the project first:
REM   docker cp spark_case_study spark-master:/opt/

docker exec spark-master bash -c ^
"spark-submit --master spark://spark-master:7077 /opt/spark_case_study/scalability/run_scalability_experiments.py"

endlocal


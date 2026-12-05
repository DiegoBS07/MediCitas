"""MediCitas analytics plane: batch extraction, PySpark ETL and warehouse publication.

Layering (decision D03.7): ``domain`` holds pure rules and schemas, ``application`` holds the use
cases, ``infrastructure`` holds the adapters (PostgreSQL, Hive Metastore, file system), ``config``
loads settings from the environment, and ``jobs`` holds thin entry points invoked by Airflow.
"""

__version__ = "0.1.0"

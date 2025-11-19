FROM apache/airflow:2.8.1

# Switch to airflow user BEFORE installing packages
USER airflow

COPY requirements.txt /requirements.txt

RUN pip install --no-cache-dir -r /requirements.txt
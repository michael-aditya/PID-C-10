FROM apache/airflow:2.10.5-python3.11

COPY src/warehouse/requirements.txt /tmp/warehouse-requirements.txt
RUN pip install --no-cache-dir -r /tmp/warehouse-requirements.txt

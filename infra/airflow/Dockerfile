FROM apache/airflow:2.9.3-python3.11

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt "psycopg[binary]==3.2.3" "boto3==1.35.99"
COPY --chown=airflow:root . /opt/mizan
WORKDIR /opt/mizan
ENV PYTHONPATH=/opt/mizan/src

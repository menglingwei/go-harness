FROM localhost/arm-lab:v1 AS deps
FROM docker.io/prefecthq/prefect:3.4.25-python3.11
WORKDIR /opt/arm
COPY --from=deps /usr/local/lib/python3.11/site-packages/ /opt/arm/lib/
ENV PYTHONPATH=/opt/arm/lib:/opt/arm
COPY pipeline.py sample.py catalog.json requirements.txt prefect_flow.py kind/runner.py ./
CMD ["python","runner.py"]

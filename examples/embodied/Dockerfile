FROM python:3.11-slim
WORKDIR /opt/arm
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline.py sample.py catalog.json ./
ENV PYTHONDONTWRITEBYTECODE=1
USER 10001:10001
ENTRYPOINT ["python","pipeline.py"]

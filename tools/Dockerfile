# The Linux container the laptop numbers in the README were measured in (Windows 11 host, Docker Desktop).
#   docker build -t lakehouse-of-loot -f tools/Dockerfile .
#   docker run --rm --cpus 16 -e SPARK_MASTER="local[16]" -v "$PWD:/src:ro" lakehouse-of-loot \
#     sh -c "cp -r /src /p && cd /p && python tools/prove.py"
FROM python:3.12
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

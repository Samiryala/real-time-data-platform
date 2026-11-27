FROM flink:2.3.0-scala_2.12

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       python3 \
       python3-pip \
       python3-venv \
    && rm -rf /var/lib/apt/lists/*

RUN python3 -m pip install --no-cache-dir --break-system-packages \
    apache-flink==2.3.0

WORKDIR /opt/flink/usrlib

CMD ["tail", "-f", "/dev/null"]

FROM flink:2.3.0-scala_2.12

USER root

# Install Python and create the "python" executable
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        python3 \
        python3-pip \
        python3-venv \
    && ln -s /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

# Install PyFlink and Pydantic
RUN python3 -m pip install --no-cache-dir --break-system-packages \
    apache-flink==2.3.0 \
    pydantic \
    pyarrow==16.1.0 \
    boto3==1.44.13

WORKDIR /opt/flink/usrlib

# Keep the submitter container running
CMD ["tail", "-f", "/dev/null"]

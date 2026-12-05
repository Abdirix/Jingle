FROM python:3.11-slim-bookworm

# Set up the development environment
WORKDIR /Jingle

# Install extra packages
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*

# Install dependencies and numpy (for dragonfly)
COPY requirements.txt setup.py ./
RUN python -m pip install --no-cache-dir --upgrade pip && \
    python -m pip install --no-cache-dir -r requirements.txt

# Expose ports for Scheduler (gRPC) and controller health.
ENV PORT 10000
EXPOSE $PORT
EXPOSE 8080

# Copy the significant files
COPY __init__.py ./
COPY worker ./worker/
COPY utility ./utility/
COPY scheduler ./scheduler/
#COPY experiments ./experiments/
COPY real_experiments ./real_experiments/

# Install Jingle project
RUN pip install -e .

# The scheduler only needs to write its experiment workdir.  Do not run the
# Kubernetes client with root privileges in a cluster.
RUN useradd --create-home --uid 10001 jingle && \
    mkdir -p /Jingle/workdirs && chown -R jingle:jingle /Jingle
USER 10001:10001

ENV PYTHONUNBUFFERED 1

# The legacy drivers import their experiment-specific ``env_gen`` as a
# top-level module. Include both directories explicitly so a clean container
# has deterministic imports (CA is the default for the generic driver).
ENV PYTHONPATH "/:/Jingle/real_experiments/ca:/Jingle/real_experiments/ws:/Jingle:${PYTHONPATH}"

ENV Jingle_SERVICE_SERVICE_PORT 10000
#ENV Jingle_SERVICE_SERVICE_HOST dns:///127.0.0.1


#CMD ["python", "/Jingle/scheduler/driver/cluster_driver.py"]
CMD ["python", "/Jingle/scheduler/driver/cluster_driver.py"]

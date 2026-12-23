# One image for the Spark master, the worker(s) and the driver that runs the jobs,
# so Spark and Python versions always match across the cluster.
FROM spark:4.0.1-python3

USER root
# Writable cache for the Kafka connector jars downloaded by --packages.
# A named volume mounted here keeps this ownership, so jars are downloaded only once.
RUN mkdir -p /opt/ivy && chown -R spark:spark /opt/ivy
USER spark

ENV PATH="/opt/spark/bin:${PATH}"

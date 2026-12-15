# Sail: a Spark Connect server written in Rust, with no JVM. PySpark clients talk to it as to
# Spark; it runs the plans on Apache DataFusion.
FROM python:3.12-slim

ARG PYSAIL_VERSION=0.8.0
RUN pip install --no-cache-dir "pysail==${PYSAIL_VERSION}"

WORKDIR /data
EXPOSE 50051

# Bind to 0.0.0.0 so the host reaches it through the published port.
CMD ["sail", "spark", "server", "--ip", "0.0.0.0", "--port", "50051"]

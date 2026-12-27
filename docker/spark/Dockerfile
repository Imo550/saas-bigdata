# Une seule image pour le Master, les Workers et Jupyter :
# le driver et les executors ont donc exactement le meme Python, le meme Spark et les memes JARs.
FROM spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root

# --- 1. Bibliotheques Python (driver + executors) ---
# --no-deps : ne pas retelecharger un second PySpark, celui de /opt/spark suffit
RUN pip3 install --no-cache-dir \
      jupyterlab==4.4.10 kafka-python==2.2.15 \
      numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0 \
      matplotlib==3.9.4 networkx==3.4.2 importlib-metadata==8.5.0 \
 && pip3 install --no-cache-dir --no-deps delta-spark==3.3.2 graphframes-py==0.10.1

# --- 2. Connecteurs Spark (JARs), telecharges une fois pour toutes ---
#   hadoop-aws            : lire/ecrire dans MinIO via s3a://  (3.3.4 = version Hadoop de Spark 3.5)
#   spark-sql-kafka-0-10  : source Kafka de Structured Streaming (parties 4 et 5)
#   delta-spark           : tables Delta Lake (partie 5)
#   graphframes-spark3    : GraphFrames (partie 6) ; GraphX est deja inclus dans Spark
ENV SPARK_PKGS=org.apache.hadoop:hadoop-aws:3.3.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8,io.delta:delta-spark_2.12:3.3.2,io.graphframes:graphframes-spark3_2.12:0.10.1
RUN set -e; \
    /opt/spark/bin/spark-shell --master 'local[1]' --conf spark.jars.ivy=/tmp/ivy \
        --packages "$SPARK_PKGS" < /dev/null; \
    for f in /tmp/ivy/jars/*.jar; do \
        nom=$(basename "$f"); nom=${nom#*_}; \
        [ -e "/opt/spark/jars/$nom" ] || cp "$f" "/opt/spark/jars/$nom"; \
    done; \
    rm -rf /tmp/ivy; \
    ls /opt/spark/jars | grep -E 'hadoop-aws|sql-kafka|delta-spark|graphframes-spark3'

# --- 3. Configuration Spark (MinIO, Delta) ---
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

# --- 4. Utilisateur uid 1000 : le meme que sous WSL, pour que les notebooks t'appartiennent ---
RUN useradd -m -u 1000 -s /bin/bash etudiant \
 && mkdir -p /opt/spark/work /opt/spark/logs /work \
 && chown etudiant:etudiant /opt/spark/work /opt/spark/logs /work

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
    PYSPARK_PYTHON=python3 \
    PATH=/opt/spark/bin:$PATH

USER etudiant
WORKDIR /work
ENTRYPOINT []

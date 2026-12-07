# Spark 3.2.1 image (Big Data Europe) + numpy.
#
# Why: PySpark MLlib (pyspark.ml) needs numpy, which the bde2020 Alpine
# images do not ship. Everything else (Spark 3.2.1, Hadoop 3.2 client
# libraries, Java 8, Python 3.7) comes from the base image unchanged.
#
# BASE is either bde2020/spark-master or bde2020/spark-worker (see
# docker-compose.spark.yml), so one Dockerfile serves both roles.
ARG BASE=bde2020/spark-master:3.2.1-hadoop3.2
FROM ${BASE}
RUN apk add --no-cache py3-numpy

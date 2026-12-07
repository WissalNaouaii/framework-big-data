# load_to_hdfs.ps1 - Upload the prepared taxi CSV into HDFS (run from the repo root on Windows).
#
# Prerequisites: the cluster is running and data/taxi_sample.csv exists
# (created by: python batch/prepare_dataset.py).
#
# Steps:
#   1. copy the files from Windows into the namenode container (/tmp)
#   2. create the HDFS directory /data/taxi and upload the files
#   3. show how HDFS split the CSV into 128 MB blocks, replicated on both DataNodes

docker cp data/taxi_sample.csv namenode:/tmp/taxi_sample.csv
docker cp data/taxi_zone_lookup.csv namenode:/tmp/taxi_zone_lookup.csv

docker exec namenode bash -c "hdfs dfs -mkdir -p /data/taxi && hdfs dfs -put -f /tmp/taxi_sample.csv /tmp/taxi_zone_lookup.csv /data/taxi/ && hdfs dfs -ls -h /data/taxi"

docker exec namenode hdfs fsck /data/taxi/taxi_sample.csv -files -blocks -locations

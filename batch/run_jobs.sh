#!/usr/bin/env bash
# =============================================================================
# run_jobs.sh - Run the 3 MapReduce jobs with Hadoop Streaming on YARN.
#
# Runs INSIDE the namenode container, where the batch/ folder has been copied
# to /batch (batch/run_all.ps1 does this from Windows):
#     docker exec namenode bash /batch/run_jobs.sh [job_name]
#
# For each job:
#   1. delete the previous HDFS output directory (MapReduce refuses to
#      overwrite an existing output, to avoid destroying results by mistake);
#   2. submit the job to YARN through the Hadoop Streaming jar. Streaming lets
#      any executable reading stdin / writing stdout act as mapper or reducer;
#   3. merge the reducer output files (part-00000...) into /batch/results/.
# =============================================================================
set -e

STREAMING_JAR="$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar"
INPUT="/data/taxi/taxi_sample.csv"            # the 288 MB CSV, 3 HDFS blocks
LOOKUP="hdfs://namenode:9000/data/taxi/taxi_zone_lookup.csv"
JOBS_DIR="/batch"
RESULTS_DIR="/batch/results"
mkdir -p "$RESULTS_DIR"

# run_job <job_dir> <has_combiner: yes|no|reducer> [extra -files entries]
run_job() {
  local job="$1" combiner="$2" extra_files="$3"
  local dir="$JOBS_DIR/$job"
  local output="/output/$job"

  echo "=================================================================="
  echo " Job: $job   (input: $INPUT  ->  output: $output)"
  echo "=================================================================="

  hdfs dfs -rm -r -f -skipTrash "$output" >/dev/null

  # Files listed in -files are shipped to every task's working directory
  # (distributed cache), so mapper/reducer are called by their bare name.
  local files="$dir/mapper.py,$dir/reducer.py"
  local combiner_opt=()
  if [ "$combiner" = "yes" ]; then
    files="$files,$dir/combiner.py"
    combiner_opt=(-combiner "python3 combiner.py")
  elif [ "$combiner" = "reducer" ]; then
    # The reducer itself is a valid combiner (sum with same in/out format)
    combiner_opt=(-combiner "python3 reducer.py")
  fi
  [ -n "$extra_files" ] && files="$files,$extra_files"

  local start=$(date +%s)
  hadoop jar "$STREAMING_JAR" \
    -D mapreduce.job.name="taxi-$job" \
    -D mapreduce.job.reduces=1 \
    -files "$files" \
    -input "$INPUT" \
    -output "$output" \
    -mapper "python3 mapper.py" \
    "${combiner_opt[@]}" \
    -reducer "python3 reducer.py"
  local end=$(date +%s)

  # Merge part-* files into one local TSV result
  hdfs dfs -getmerge "$output" "$RESULTS_DIR/$job.tsv"
  echo ">>> $job finished in $((end - start)) s -> $RESULTS_DIR/$job.tsv ($(wc -l < "$RESULTS_DIR/$job.tsv") lines)"
  echo
}

ONLY="$1"   # optional: run a single job

[ -z "$ONLY" -o "$ONLY" = "trips_per_hour" ]      && run_job trips_per_hour reducer
[ -z "$ONLY" -o "$ONLY" = "avg_fare_by_payment" ] && run_job avg_fare_by_payment yes
[ -z "$ONLY" -o "$ONLY" = "revenue_by_zone" ]     && run_job revenue_by_zone yes "$LOOKUP"

echo "All results:"
ls -l "$RESULTS_DIR"

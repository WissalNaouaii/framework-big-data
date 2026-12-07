# run_all.ps1 - Run the whole batch part from Windows (repo root).
#
#   1. copy the batch/ folder into the namenode container (/batch)
#   2. run run_jobs.sh inside the container (submits the 3 jobs to YARN)
#   3. copy the results back to batch/results/ on Windows
#
# Prerequisite: python3 installed on namenode, nodemanager1, nodemanager2
# (see docker/install-python.sh) and the dataset loaded in HDFS (load_to_hdfs.ps1).

param([string]$Job = "")

docker exec namenode rm -rf /batch
docker cp batch namenode:/batch
# Windows line endings would break bash: normalise the script first
docker exec namenode bash -c "sed -i 's/\r$//' /batch/run_jobs.sh"
docker exec namenode bash /batch/run_jobs.sh $Job
New-Item -ItemType Directory -Force batch/results | Out-Null
docker cp namenode:/batch/results/. batch/results/
Get-ChildItem batch/results

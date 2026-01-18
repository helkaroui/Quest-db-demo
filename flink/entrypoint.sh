#!/usr/bin/env bash
set -e

# Start JobManager + TaskManager
/opt/flink/bin/start-cluster.sh

# Wait a few seconds to ensure JobManager is up
sleep 5

# Submit the job
/opt/flink/bin/flink run -p2 --class $FLINK_JOB_CLASS /opt/flink/usrlib/job-assembly-0.1.0.jar


tail -f /opt/flink/log/*

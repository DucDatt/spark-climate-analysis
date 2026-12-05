"""Render a SparkApplication manifest for the GHCN pipeline.

usage: sparkapp.py NAME EXECUTORS [pipeline args...]  > app.yaml
"""
import json
import os
import sys

name, executors, *args = sys.argv[1:]
executors = int(executors)
cores = 2

env = [
    {"name": "PYTHONPATH", "value": "/data/pylib"},
    {"name": "OMP_NUM_THREADS", "value": "1"},
    {"name": "OPENBLAS_NUM_THREADS", "value": "1"},
]
data_mounts = [
    {"name": "data", "mountPath": "/data"},
    {"name": "app", "mountPath": "/opt/app"},
]

# Node kiet-lab-rke2-3 currently cannot mount Longhorn volumes (CSI driver not
# registered with kubelet), so keep Spark pods off it. Override with SPARK_EXCLUDE_NODES="".
exclude = [n for n in os.environ.get("SPARK_EXCLUDE_NODES", "kiet-lab-rke2-3").split(",") if n]
affinity = (
    {
        "nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [
                    {"matchExpressions": [{"key": "kubernetes.io/hostname", "operator": "NotIn", "values": exclude}]}
                ]
            }
        }
    }
    if exclude
    else None
)

app = {
    "apiVersion": "sparkoperator.k8s.io/v1beta2",
    "kind": "SparkApplication",
    "metadata": {"name": name, "namespace": "spark-jobs", "labels": {"project": "ghcn"}},
    "spec": {
        "type": "Python",
        "pythonVersion": "3",
        "mode": "cluster",
        "image": "docker.io/apache/spark:4.0.4",
        "imagePullPolicy": "IfNotPresent",
        "mainApplicationFile": "local:///opt/app/ghcn_pipeline.py",
        "arguments": ["--run-id", name, *args],
        "sparkVersion": "4.0.4",
        "restartPolicy": {"type": "Never"},
        "sparkConf": {
            "spark.eventLog.enabled": "true",
            "spark.eventLog.dir": "file:/mnt/spark-events",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.shuffle.partitions": "128",
            # write partitioned Parquet without a per-task sort: avoids heavy local spill that
            # starved the node disk hosting the Longhorn replica (r/w timeouts -> volume fault)
            "spark.sql.maxConcurrentOutputFileWriters": "8",
            # start jobs only once every executor is up, so stage timings are comparable
            "spark.scheduler.minRegisteredResourcesRatio": "1.0",
            "spark.scheduler.maxRegisteredResourcesWaitingTime": "180s",
            "spark.sql.autoBroadcastJoinThreshold": "64m",
            "spark.sql.execution.arrow.pyspark.enabled": "true",
            "spark.executor.instances": str(executors),
            "spark.executor.cores": str(cores),
            "spark.kubernetes.executor.deleteOnTermination": "true",
            "spark.ui.showConsoleProgress": "false",
        },
        "volumes": [
            {"name": "data", "persistentVolumeClaim": {"claimName": "ghcn-data"}},
            {"name": "app", "configMap": {"name": "ghcn-app"}},
            {"name": "events", "persistentVolumeClaim": {"claimName": "spark-events"}},
        ],
        "driver": {
            "cores": 1,
            "coreRequest": "1",
            "memory": "2g",
            "serviceAccount": "spark-operator-spark",
            "env": env,
            "volumeMounts": data_mounts + [{"name": "events", "mountPath": "/mnt/spark-events"}],
            "labels": {"project": "ghcn"},
        },
        "executor": {
            "instances": executors,
            "cores": cores,
            "coreRequest": str(cores),
            "memory": "2g",
            "memoryOverhead": "1280m",
            "env": env,
            "volumeMounts": data_mounts,
            "labels": {"project": "ghcn"},
        },
    },
}
# extra Spark conf from env: SPARK_EXTRA_CONF="k=v,k=v"
for kv in filter(None, os.environ.get("SPARK_EXTRA_CONF", "").split(",")):
    k, v = kv.split("=", 1)
    app["spec"]["sparkConf"][k] = v
if affinity:
    app["spec"]["driver"]["affinity"] = affinity
    app["spec"]["executor"]["affinity"] = affinity
print(json.dumps(app, indent=2))

"""Author the four-stage educational training DAG with Hera7.2.0."""

import sys

from hera.workflows import DAG, Container, Workflow
from hera.workflows import models as m

name = sys.argv[1]
with Workflow(
    name=name,
    namespace="lg-training",
    entrypoint="training",
    parallelism=1,
    image_pull_secrets=[m.LocalObjectReference(name="ghcr-pull")],
    volumes=[
        m.Volume(
            name="work",
            persistent_volume_claim=m.PersistentVolumeClaimVolumeSource(
                claim_name="hera-training-data"
            ),
        ),
        m.Volume(
            name="input", config_map=m.ConfigMapVolumeSource(name="hera-training-input")
        ),
    ],
    security_context=m.PodSecurityContext(
        run_as_non_root=True, run_as_user=10001, fs_group=10001
    ),
) as workflow:
    stages = {}
    for stage in ("preprocess", "train", "evaluate", "register"):
        stages[stage] = Container(
            name=stage,
            image="ghcr.io/nhatminh06/liquiditygraph-inference@sha256:07a10e57bf7b097e764dd7231989f5e0de5a51137e5c7c72c101292f242c5323",
            command=["python", "/input/task.py", stage, name],
            env=[m.EnvVar(name="PYTHONPATH", value="/app")],
            resources=m.ResourceRequirements(
                requests={"cpu": "50m", "memory": "256Mi"},
                limits={"cpu": "150m", "memory": "1Gi"},
            ),
            volume_mounts=[
                m.VolumeMount(name="work", mount_path="/work"),
                m.VolumeMount(name="input", mount_path="/input", read_only=True),
            ],
        )
    with DAG(name="training"):
        a = stages["preprocess"](name="preprocessing")
        b = stages["train"](name="training")
        c = stages["evaluate"](name="evaluation")
        d = stages["register"](name="mlflow-registration")
        a >> b >> c >> d
print(workflow.to_yaml())

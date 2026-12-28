"""Create the MinIO bucket and least-privilege S3 user without printing secrets."""

import argparse
import base64
import json
import subprocess
from pathlib import Path

POLICY = r"""{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket","s3:GetBucketLocation","s3:ListBucketMultipartUploads"],"Resource":["arn:aws:s3:::liquiditygraph"]},{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":["arn:aws:s3:::liquiditygraph/*"]}]}"""
COMMAND = f"""set -eu
export MC_CONFIG_DIR=/tmp/mc-bootstrap
trap 'rm -rf /tmp/mc-bootstrap /tmp/policy.json' EXIT
mc alias set local http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb --ignore-existing local/liquiditygraph >/dev/null
printf '%s\\n' '{POLICY}' > /tmp/policy.json
IFS= read -r APP_ACCESS_KEY
IFS= read -r APP_SECRET_KEY
mc admin policy info local liquiditygraph-s3 >/dev/null 2>&1 || mc admin policy create local liquiditygraph-s3 /tmp/policy.json >/dev/null
mc admin user info local "$APP_ACCESS_KEY" >/dev/null 2>&1 || mc admin user add local "$APP_ACCESS_KEY" "$APP_SECRET_KEY" >/dev/null
mc admin policy attach local liquiditygraph-s3 --user "$APP_ACCESS_KEY" >/dev/null
"""


def kubectl(kubeconfig, namespace, *args, data=None):
    return subprocess.run(
        [
            "kubectl",
            "--kubeconfig",
            str(kubeconfig),
            "-n",
            namespace,
            *args,
        ],
        input=data,
        text=True,
        capture_output=True,
        check=True,
    )


def bootstrap(kubeconfig, namespace="lg-batch", pod="minio-0"):
    secret = json.loads(
        kubectl(kubeconfig, namespace, "get", "secret", "minio-s3", "-o", "json").stdout
    )
    values = [
        base64.b64decode(secret["data"][key]).decode()
        for key in ("accessKey", "secretKey")
    ]
    kubectl(
        kubeconfig,
        namespace,
        "exec",
        "-i",
        pod,
        "--",
        "/bin/sh",
        "-ec",
        COMMAND,
        data="\n".join(values) + "\n",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", type=Path, required=True)
    parser.add_argument("--namespace", default="lg-batch")
    parser.add_argument("--pod", default="minio-0")
    args = parser.parse_args()
    try:
        bootstrap(args.kubeconfig, args.namespace, args.pod)
    except subprocess.CalledProcessError as exc:
        raise SystemExit(f"MinIO bootstrap failed (exit {exc.returncode})") from None
    print(
        "MinIO bucket and bucket-scoped S3 account ready; credentials stayed in Secret/stdin."
    )

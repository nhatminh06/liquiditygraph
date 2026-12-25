"""Build one replacement candidate without executing the inherited image."""

import hashlib
import shutil
import subprocess
import urllib.request
from pathlib import Path

BASE = "sha256:bc8d0cd393751084d439a74c7c271e38fbde13114e6c5dc1b9b8009c1f0595c7"
ARTIFACTS = [
    (
        "org/apache/flink",
        "flink-connector-kafka",
        "3.4.0-1.20",
        "0deab094f7f54df9e8cb7c77c15b4392e1f9923f98f8972b4346f6ff384bf5e6",
    ),
    (
        "org/apache/flink",
        "flink-connector-base",
        "1.20.5",
        "c67b3efbad9c9ebfd72ae91797cf4e7e3d8daa10e263f16f177fe12e05042a22",
    ),
    (
        "org/apache/kafka",
        "kafka-clients",
        "4.2.2",
        "109b6c65c134fd65a424563c8377510f4d42e278e9fef0961d0450173e65496a",
    ),
    (
        "at/yawk/lz4",
        "lz4-java",
        "1.11.4",
        "58c8e0b813960d2a248e050c353baea73139b48a2ffc55382d42c69707e17325",
    ),
    (
        "org/xerial/snappy",
        "snappy-java",
        "1.1.10.9",
        "35228628442e4b9797681c7cbd3b26594f6da3379159dbd0cb07094ed3aece0d",
    ),
]


def build():
    if shutil.disk_usage(".").free < 25 * 1024**3:
        raise RuntimeError("disk reserve below 25 GiB")
    context = Path(".build/stream-image-m448r1")
    dependencies = context / "deps"
    dependencies.mkdir(parents=True, exist_ok=True)
    libraries = Path(".build/flink-libs")
    if not libraries.is_dir():
        libraries.mkdir()
        container = subprocess.check_output(
            ["docker", "create", BASE], text=True
        ).strip()
        try:
            subprocess.run(
                ["docker", "cp", f"{container}:/opt/flink/lib/.", str(libraries)],
                check=True,
            )
        finally:
            subprocess.run(["docker", "rm", container], check=True)
    for group, artifact, version, digest in ARTIFACTS:
        name = f"{artifact}-{version}.jar"
        destination = dependencies / name
        if not destination.exists():
            with urllib.request.urlopen(
                f"https://repo.maven.apache.org/maven2/{group}/{artifact}/{version}/{name}",
                timeout=30,
            ) as response:
                destination.write_bytes(response.read())
        if hashlib.sha256(destination.read_bytes()).hexdigest() != digest:
            raise RuntimeError(f"dependency checksum mismatch: {name}")
    classes = Path(".build/stream-classes")
    classes.mkdir(exist_ok=True)
    subprocess.run(
        [
            "javac",
            "-proc:none",
            "--release",
            "17",
            "-cp",
            f"{libraries}/*:{dependencies}/*",
            "-d",
            str(classes),
            "streaming/FinancialJob.java",
        ],
        check=True,
    )
    subprocess.run(
        [
            "jar",
            "--create",
            "--file",
            str(context / "financial.jar"),
            "-C",
            str(classes),
            ".",
        ],
        check=True,
    )
    # COPY replaces the inherited shaded application; no RUN or parent execution.
    inspected = subprocess.check_output(
        [
            "docker",
            "image",
            "inspect",
            "cogniflow-flink:s21-20261222",
            "--format",
            "{{.Id}}",
        ],
        text=True,
    ).strip()
    if inspected != BASE:
        raise RuntimeError("parent image identity changed")
    recipe = "FROM cogniflow-flink:s21-20261222\nCOPY --chown=flink:flink deps/ /opt/flink/lib/\nCOPY --chown=flink:flink financial.jar /opt/flink/usrlib/cogniflow-streaming.jar\n"
    subprocess.run(
        [
            "docker",
            "build",
            "-t",
            "liquiditygraph-flink:m4.4.8-r1",
            "-f",
            "-",
            str(context),
        ],
        input=recipe,
        text=True,
        check=True,
    )


if __name__ == "__main__":
    build()

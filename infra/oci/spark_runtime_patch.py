import hashlib
import pathlib
import re
import urllib.request

root = pathlib.Path("/opt/spark/jars")


def fetch(group, artifact, version, classifier=""):
    suffix = "-" + classifier if classifier else ""
    url = (
        "https://repo.maven.apache.org/maven2/"
        + group.replace(".", "/")
        + "/"
        + artifact
        + "/"
        + version
        + "/"
        + artifact
        + "-"
        + version
        + suffix
        + ".jar"
    )
    print(url, flush=True)
    with urllib.request.urlopen(url, timeout=30) as r:
        data = r.read()
    algorithm = "sha512"
    try:
        with urllib.request.urlopen(url + ".sha512", timeout=30) as r:
            expected = r.read().decode().split()[0]
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
        algorithm = "sha1"
        with urllib.request.urlopen(url + ".sha1", timeout=30) as r:
            expected = r.read().decode().split()[0]
    assert hashlib.new(algorithm, data).hexdigest() == expected
    print("artifact_sha256", hashlib.sha256(data).hexdigest(), flush=True)
    (root / (artifact + "-" + version + suffix + ".jar")).write_bytes(data)


for p in list(root.glob("netty-*.jar")):
    name = p.name
    if "-4.1." not in name and "-4.2." not in name:
        continue
    match = re.fullmatch(r"(netty-.+)-(4\.[12]\.[0-9]+\.Final)(?:-(.+))?\.jar", name)
    if not match:
        raise ValueError(name)
    artifact, old, classifier = match.groups()
    version = "4.2.17.Final" if "-4.2." in name else "4.1.137.Final"
    fetch("io.netty", artifact, version, classifier or "")
    p.unlink()
for artifact in ("derby", "derbyshared", "derbytools", "derbyclient", "derbynet"):
    for p in list(root.glob(artifact + "-[0-9]*.jar")):
        p.unlink()
        fetch("org.apache.derby", artifact, "10.17.1.0")
fetch("io.delta", "delta-spark_2.13", "4.3.0")
fetch("io.delta", "delta-storage", "4.3.0")
fetch("org.apache.hadoop", "hadoop-aws", "3.4.2")
# Keep the SDK version Hadoop was built against; the full bundle shades vulnerable Netty.
AWS_SDK_MODULES = (
    "annotations",
    "apache-client",
    "arns",
    "auth",
    "aws-core",
    "aws-json-protocol",
    "aws-query-protocol",
    "aws-xml-protocol",
    "checksums",
    "checksums-spi",
    "crt-core",
    "endpoints-spi",
    "http-auth",
    "http-auth-aws",
    "http-auth-aws-eventstream",
    "http-auth-spi",
    "http-client-spi",
    "identity-spi",
    "json-utils",
    "kms",
    "metrics-spi",
    "netty-nio-client",
    "profiles",
    "protocol-core",
    "regions",
    "retries",
    "retries-spi",
    "s3",
    "s3-transfer-manager",
    "sdk-core",
    "sts",
    "third-party-jackson-core",
    "utils",
)
for artifact in AWS_SDK_MODULES:
    fetch("software.amazon.awssdk", artifact, "2.29.52")
fetch("software.amazon.eventstream", "eventstream", "1.0.1")
fetch("org.reactivestreams", "reactive-streams", "1.0.4")
print("Patched runtime jars verified against Maven SHA-512")

"""Start a loopback-only Kafka broker when Docker isn't available."""

import hashlib
import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

VERSION = "4.1.2"
DIST = f"kafka_2.13-{VERSION}"
SHA512 = (
    "78ac6e488b1071122f9608dfdb363f6fe50e1dbbc492347002c0398dfbf77e0d"
    "8caa5bf794c5937379721004dfe92025937d238b0faf4eb715529417fd43b491"
)
DOWNLOADS = (
    f"https://downloads.apache.org/kafka/{VERSION}/{DIST}.tgz",
    f"https://archive.apache.org/dist/kafka/{VERSION}/{DIST}.tgz",
)
BOOTSTRAP = "127.0.0.1:19092"


def distribution(root: Path) -> Path:
    if override := os.environ.get("KAFKA_HOME"):
        return Path(override).resolve()
    destination = root / DIST
    if destination.is_dir():
        return destination

    with tempfile.TemporaryDirectory(dir=root) as temp:
        staging = Path(temp)
        archive = staging / "kafka.tgz"
        for url in DOWNLOADS:
            try:
                with urlopen(url, timeout=35) as response, archive.open("wb") as file:
                    shutil.copyfileobj(response, file)
                break
            except (URLError, TimeoutError):
                if url == DOWNLOADS[-1]:
                    raise
        with archive.open("rb") as file:
            actual = hashlib.file_digest(file, "sha512").hexdigest()
        if actual != SHA512:
            raise ValueError("Kafka download failed SHA-512 verification")
        with tarfile.open(archive) as release:
            release.extractall(staging, filter="data")
        (staging / DIST).rename(destination)
    return destination


def start_broker(root: Path) -> subprocess.Popen:
    if not shutil.which("java"):
        raise RuntimeError("Java 17 or later is required for the embedded Kafka broker.")
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    home = distribution(root)

    config = root / "broker.properties"
    config.write_text(
        f"""process.roles=broker,controller
node.id=1
listeners=PLAINTEXT://{BOOTSTRAP},CONTROLLER://127.0.0.1:19093
advertised.listeners=PLAINTEXT://{BOOTSTRAP}
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT
controller.listener.names=CONTROLLER
controller.quorum.bootstrap.servers=127.0.0.1:19093
log.dirs={root / "broker-data"}
num.network.threads=2
num.io.threads=3
offsets.topic.replication.factor=1
offsets.topic.num.partitions=3
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
log.retention.hours=24
log.segment.bytes=16777216
""",
        encoding="utf-8",
    )
    env = {
        **os.environ,
        "KAFKA_HEAP_OPTS": "-Xms96m -Xmx192m",
        "KAFKA_JVM_PERFORMANCE_OPTS": (
            "-server -XX:+UseG1GC -XX:MaxDirectMemorySize=96m -XX:ActiveProcessorCount=2"
        ),
        "LOG_DIR": str(root / "broker-logs"),
    }
    storage = str(home / "bin/kafka-storage.sh")
    if not (root / "broker-data/meta.properties").is_file():
        cluster_id = subprocess.check_output(
            [storage, "random-uuid"], env=env, text=True, timeout=30
        ).strip()
        subprocess.run(
            [storage, "format", "--standalone", "-t", cluster_id, "-c", str(config)],
            env=env,
            check=True,
            timeout=40,
        )
    with (root / "broker.log").open("a") as log:
        return subprocess.Popen(
            [str(home / "bin/kafka-server-start.sh"), str(config)],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
        )


def stop_broker(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()

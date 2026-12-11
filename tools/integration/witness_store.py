"""Disposable S3 conditional-write fixture; never a production object store.

The published community server is built into a scratch image from its pinned
GitHub release asset. No registry account or running application data is used.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from pathlib import Path

from pki import openssl, private_write
from redis_cluster import local_docker_only

ROOT = Path(__file__).resolve().parents[2]
RELEASE = "RELEASE.2025-09-07T16-13-09Z"
LABEL = "memoryplanet.test.witness-store"


def command(*args: str, **kwargs) -> str:
    result = subprocess.run(
        args,
        check=True,
        text=True,
        capture_output=True,
        timeout=kwargs.pop("timeout", 30),
        **kwargs,
    )
    return result.stdout.strip()


def image() -> str:
    architecture = command("docker", "info", "--format", "{{.Architecture}}")
    architecture = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
    }.get(architecture)
    if architecture is None:
        raise RuntimeError(
            "S3 witness fixture supports Linux amd64/arm64 Docker engines"
        )
    tag = "memoryplanet-witness-s3:check-" + architecture
    if (
        subprocess.run(
            ["docker", "image", "inspect", tag], capture_output=True
        ).returncode
        == 0
    ):
        return tag
    cache = ROOT / ".local" / "witness-store" / architecture
    cache.mkdir(parents=True, mode=0o700, exist_ok=True)
    binary = cache / "minio"
    asset = f"minio.linux-{architecture}.{RELEASE}"
    origin = f"https://github.com/minio/minio/releases/download/{RELEASE}/{asset}"
    with urllib.request.urlopen(origin + ".sha256sum", timeout=30) as response:
        expected = response.read(4096).decode().split()[0]
    if len(expected) != 64:
        raise RuntimeError("invalid witness fixture release checksum")
    if (
        not binary.exists()
        or hashlib.sha256(binary.read_bytes()).hexdigest() != expected
    ):
        temporary = cache / ".minio-download"
        try:
            digest = hashlib.sha256()
            total = 0
            with urllib.request.urlopen(origin, timeout=30) as response, temporary.open(
                "wb"
            ) as output:
                while block := response.read(1 << 20):
                    total += len(block)
                    if total > 128 << 20:
                        raise RuntimeError(
                            "S3 fixture binary exceeds its download bound"
                        )
                    digest.update(block)
                    output.write(block)
            if digest.hexdigest() != expected:
                raise RuntimeError("witness fixture release checksum mismatch")
            temporary.chmod(0o755)
            temporary.replace(binary)
        finally:
            temporary.unlink(missing_ok=True)
    with tempfile.TemporaryDirectory(prefix="witness-image-") as temporary:
        dockerfile = Path(temporary) / "Dockerfile"
        dockerfile.write_text(
            'FROM scratch\nCOPY minio /minio\nENTRYPOINT ["/minio"]\n'
        )
        command(
            "docker",
            "build",
            "--network=none",
            "-f",
            str(dockerfile),
            "-t",
            tag,
            str(cache),
            timeout=120,
        )
    return tag


def cleanup(name: str, token: str) -> None:
    try:
        inspected = json.loads(command("docker", "inspect", name))[0]
        if inspected["Config"].get("Labels", {}).get(LABEL) != token:
            raise RuntimeError("refusing to alter a foreign S3 witness container")
        command("docker", "rm", "-f", "-v", name)
    except (OSError, RuntimeError, subprocess.SubprocessError):
        print(
            "Could not clean the S3 witness fixture; inspect its test label.",
            flush=True,
        )


def start_witness_store(
    stack: ExitStack, directory: Path, *, tls: bool = False
) -> Path:
    local_docker_only()
    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    certificate = directory / "certs/public.crt"
    if tls:
        certificate.parent.mkdir(mode=0o700)
        openssl(
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-noenc",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-keyout",
            str(certificate.parent / "private.key"),
            "-out",
            str(certificate),
            "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1",
            "-addext",
            "extendedKeyUsage=serverAuth",
        )
    token = secrets.token_hex(8)
    access, secret = "fixture-" + token, secrets.token_urlsafe(32)
    private_write(directory / "access-key", access)
    private_write(directory / "secret-key", secret)
    name = "mp-witness-store-" + token
    stack.callback(cleanup, name, token)
    command(
        "docker",
        "run",
        "--rm",
        "-d",
        "--name",
        name,
        "--label",
        f"{LABEL}={token}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--memory=512m",
        "--cpus=1",
        "--tmpfs",
        "/data:rw,mode=1777,size=128m",
        "--tmpfs",
        "/tmp:rw,mode=1777,size=32m",
        "-p",
        "127.0.0.1::9000",
        "-v",
        f"{directory}:/run/credentials:ro",
        "-e",
        "MINIO_ROOT_USER_FILE=/run/credentials/access-key",
        "-e",
        "MINIO_ROOT_PASSWORD_FILE=/run/credentials/secret-key",
        "-e",
        "MINIO_BROWSER=off",
        "-e",
        "MINIO_UPDATE=off",
        "-e",
        "MINIO_REGION_NAME=us-east-1",
        image(),
        "--certs-dir",
        "/run/credentials/certs" if tls else "/tmp/certs",
        "server",
        "/data",
        "--address",
        ":9000",
        "--console-address",
        "127.0.0.1:9001",
    )
    published = command("docker", "port", name, "9000/tcp")
    host, separator, port = published.partition(":")
    if host != "127.0.0.1" or separator != ":" or not port.isdigit():
        raise RuntimeError("S3 witness fixture requires one loopback port")
    endpoint = ("https" if tls else "http") + "://127.0.0.1:" + port
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(
                endpoint + "/minio/health/ready",
                timeout=1,
                context=ssl.create_default_context(cafile=str(certificate))
                if tls
                else None,
            ) as response:
                if response.status == 200:
                    break
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.1)
    else:
        raise RuntimeError("isolated witness S3 did not become ready")
    manifest = directory / "object-store.json"
    private_write(
        manifest,
        json.dumps(
            {
                "endpoint": endpoint,
                "region": "us-east-1",
                "bucket": "fixture-" + token,
                "access_key": access,
                "secret_key": secret,
                **({"ca_file": str(certificate)} if tls else {}),
            }
        ),
    )
    command(
        "go",
        "run",
        str(ROOT / "tools/integration/witness_setup.go"),
        cwd=ROOT,
        env=os.environ | {"MP_TEST_WITNESS_STORE": str(manifest)},
        timeout=180,
    )
    return manifest

#!/usr/bin/env python3
"""Verify actual Media image/video workers on Linux with disposable dependencies.

The native worker uses codec libraries from an existing image in a read-only
filesystem namespace. The production inner decoder sandbox remains mandatory.
This does not qualify Kubernetes/AppArmor deployment or actual Memories reception.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shlex
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

import shards
from check import NATS_IMAGE, broker_configuration, published_port
from object_store import start_object_store
from pki import certificates, private_write

ROOT = Path(__file__).resolve().parents[2]
LABEL = "memoryplanet.test.codec-tools"
CASES = ("TestMediaImageCodecRuntimeProcess", "TestMediaVideoCodecRuntimeProcess")


def copy_tools(stack: ExitStack, directory: Path, image: str) -> Path:
    # Never start the cached image's application binary. Tests build the current
    # application; only /usr libraries and system tools come from this image.
    image_id = shards.command(
        "docker", "image", "inspect", image, "--format", "{{.Id}}"
    )
    if not image_id.startswith("sha256:") or len(image_id) != 71:
        raise RuntimeError("a locally available codec tools image is required")
    token = secrets.token_hex(8)
    name = f"mp-codec-tools-{token}"
    shards.command(
        "docker",
        "create",
        "--name",
        name,
        "--label",
        f"{LABEL}={token}",
        "--network=none",
        "--entrypoint=/bin/true",
        image_id,
    )

    def remove_container() -> None:
        state = json.loads(shards.command("docker", "inspect", name))[0]
        if state["Config"].get("Labels", {}).get(LABEL) != token:
            raise RuntimeError("refusing to alter an unowned codec tools container")
        shards.command("docker", "rm", "-v", name)

    stack.callback(remove_container)
    tools = directory / "usr"
    shards.command("docker", "cp", f"{name}:/usr", str(tools), timeout=180)
    for binary in (
        "bwrap",
        "prlimit",
        "ffmpeg",
        "ffprobe",
        "vips",
        "vipsheader",
        "vipsthumbnail",
    ):
        if not (tools / "bin" / binary).is_file():
            raise RuntimeError(f"codec tools image is missing {binary}")
    return tools


def native_launcher(directory: Path, tools: Path) -> tuple[Path, list[str]]:
    bwrap = shutil.which("bwrap")
    if not bwrap:
        raise RuntimeError("the Linux host needs bubblewrap for the native codec check")
    command = [
        bwrap,
        "--unshare-user",
        "--uid",
        "10001",
        "--gid",
        "10001",
        "--die-with-parent",
        "--new-session",
        "--ro-bind",
        "/",
        "/",
        "--ro-bind",
        str(tools),
        "/usr",
        "--bind",
        "/tmp",
        "/tmp",
        "--dev",
        "/dev",
        "--unshare-pid",
        "--proc",
        "/proc",
        "--as-pid-1",
    ]
    path = directory / "codec-launcher"
    private_write(path, "#!/bin/sh\nset -eu\nexec " + shlex.join(command) + ' "$@"\n')
    path.chmod(0o700)
    return path, command


def verify(binary: Path, environment: dict[str, str]) -> None:
    pattern = "|".join(CASES)
    listed = shards.command(str(binary), f"-test.list=^({pattern})$", env=environment)
    if set(listed.splitlines()) != set(CASES):
        raise RuntimeError("required actual codec process checks are missing")
    process = subprocess.Popen(
        [str(binary), "-test.v", f"-test.run=^({pattern})$", "-test.timeout=180s"],
        cwd=ROOT,
        env=environment,
        start_new_session=True,
    )
    try:
        result = process.wait(timeout=160)
    except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
        stop_owned_group(process)
        if isinstance(error, KeyboardInterrupt):
            raise
        raise RuntimeError("actual codec process verification timed out") from None
    if result:
        raise subprocess.CalledProcessError(result, process.args)


def stop_owned_group(process: subprocess.Popen) -> None:
    # Call only for this check's start_new_session child. Keep its leader
    # unreaped while stopping the group, preventing reuse of that group ID.
    if process.returncode is not None:
        return
    try:
        own_group = os.getpgid(process.pid) == process.pid
    except ProcessLookupError:
        process.wait(timeout=10)
        return
    if not own_group:
        process.kill()
        process.wait(timeout=10)
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
        time.sleep(1)
    finally:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait(timeout=10)


def run(postgres_image: str, codec_image: str) -> None:
    if sys.platform != "linux":
        raise RuntimeError("the native codec boundary check requires Linux")
    shards.local_docker_only()
    environment = os.environ | {"GOMAXPROCS": "2"}
    with tempfile.TemporaryDirectory(
        prefix="mp-codec-check-"
    ) as temporary, ExitStack() as stack:
        state = Path(temporary)
        state.chmod(0o700)
        tools = copy_tools(stack, state, codec_image)
        launcher, prefix = native_launcher(state, tools)
        binary, application, probe = (
            state / "media.test",
            state / "media",
            state / "sandbox-check",
        )
        shards.command(
            "go",
            "test",
            "-c",
            "-race",
            "-tags=integration",
            "-o",
            str(binary),
            "./services/media/internal/postgres",
            env=environment,
            timeout=180,
        )
        shards.command(
            "go",
            "build",
            "-race",
            "-o",
            str(application),
            "./services/media/cmd/media",
            env=environment,
            timeout=180,
        )
        shards.command(
            "go",
            "build",
            "-o",
            str(probe),
            "./pkg/platform/cmd/sandbox-check",
            env=environment | {"CGO_ENABLED": "0"},
            timeout=180,
        )
        # Fail before creating dependencies if isolation itself is unavailable.
        subprocess.run(prefix + ["--", str(probe)], cwd=ROOT, timeout=40, check=True)
        certificates(state, key_algorithm="ec-p256")
        token, epoch = secrets.token_hex(8), str(uuid.uuid4())
        nodes = [
            shards.start(stack, state, postgres_image, token, index)
            for index in range(2)
        ]
        private_write(
            state / "shards.json",
            json.dumps({"format": 1, "epoch": epoch, "nodes": nodes}),
        )
        private_write(
            state / "nats.conf",
            json.dumps(broker_configuration({"recovery_epoch": epoch})),
        )
        broker = f"mp-sql-shards-{token}-nats"
        shards.command(
            "docker",
            "run",
            "-d",
            "--name",
            broker,
            "--label",
            f"{shards.LABEL}={token}",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--memory=128m",
            "--cpus=1",
            "--tmpfs",
            "/data:rw,mode=1777,size=256m",
            "-p",
            "127.0.0.1::4222",
            "-v",
            f"{state}/nats.conf:/etc/nats/nats.conf:ro",
            "-v",
            f"{state}/pki/nats:/run/workload:ro",
            NATS_IMAGE,
            "-c",
            "/etc/nats/nats.conf",
        )
        stack.callback(shards.cleanup, broker, token)
        objects = start_object_store(stack, state / "objects")
        environment |= {
            "MP_TEST_SQL_SHARDS": str(state / "shards.json"),
            "MP_FIXTURE_DIR": str(state),
            "MP_TEST_MEDIA_BINARY": str(application),
            "MP_TEST_MEDIA_CODEC_LAUNCHER": str(launcher),
            "MP_TEST_NATS_URL": f"tls://127.0.0.1:{published_port(broker, 4222)}",
            "MP_TEST_OBJECT_STORE": str(objects),
        }
        shards.command(
            "go",
            "run",
            "./tools/integration/broker.go",
            env=environment | {"MP_RECOVERY_EPOCH": epoch},
            timeout=30,
        )
        verify(binary, environment)
        print(
            "Actual native image/video processing, physical derivatives, quota and result acknowledgements passed.",
            flush=True,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--postgres-image", required=True, help="Locally built PostgreSQL test image"
    )
    parser.add_argument(
        "--codec-image",
        required=True,
        help="Locally built Media codec image supplying system tools",
    )
    arguments = parser.parse_args()
    try:
        run(arguments.postgres_image, arguments.codec_image)
    except KeyboardInterrupt:
        print("Native codec verification interrupted.", flush=True)
        return 130
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        print(str(error), flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

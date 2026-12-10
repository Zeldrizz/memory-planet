#!/usr/bin/env python3
"""Build the application image set used by the deployment charts."""

import argparse
import re
import shlex
import subprocess
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class Image:
    name: str
    dockerfile: str
    target: str | None = None


IMAGES = (
    Image("identity", "services/identity/Dockerfile"),
    Image("memories", "services/memories/Dockerfile"),
    Image("media", "services/media/Dockerfile", "api"),
    Image("discovery", "services/discovery/Dockerfile"),
    Image("archives", "services/archives/Dockerfile", "api"),
    Image("privacy-journal", "services/privacy-journal/Dockerfile"),
    Image("journey-prober", "services/journey-prober/Dockerfile"),
    Image("web-bff", "services/web-bff/Dockerfile"),
    Image("media-codec", "services/media/Dockerfile", "codec"),
    Image("archives-worker", "services/archives/Dockerfile", "worker"),
    Image("postgres", "deploy/images/postgresql.Dockerfile"),
    Image("security-profiles", "deploy/images/security-profiles.Dockerfile"),
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--registry",
        default="ghcr.io/zeldrizz",
        help="Registry and account, without an image name",
    )
    parser.add_argument(
        "--tag", required=True, help="Immutable release tag or commit identifier"
    )
    parser.add_argument(
        "--platform", default="linux/amd64", choices=("linux/amd64", "linux/arm64")
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=2,
        choices=range(1, 9),
        help="Go compiler parallelism per sequential build",
    )
    parser.add_argument(
        "--push",
        action="store_true",
        help="Publish images instead of loading them into the local Docker engine",
    )
    parser.add_argument(
        "--print", action="store_true", help="Print build commands without running them"
    )
    parser.add_argument(
        "images", nargs="*", help="Selected image names; omitted means the complete set"
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z0-9][a-z0-9.:-]*(/[a-z0-9][a-z0-9._-]*)+", args.registry):
        parser.error("--registry must contain a registry host and an account")
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}", args.tag) or args.tag in {
        "latest",
        "local",
    }:
        parser.error("--tag must identify an immutable release, not latest/local")
    known = {image.name for image in IMAGES}
    unknown = set(args.images) - known
    if unknown:
        parser.error("unknown images: " + ", ".join(sorted(unknown)))
    for image in IMAGES:
        if args.images and image.name not in args.images:
            continue
        reference = f"{args.registry}/memory-planet-{image.name}:{args.tag}"
        command = [
            "docker",
            "buildx",
            "build",
            "--platform",
            args.platform,
            "--file",
            image.dockerfile,
            "--tag",
            reference,
            "--build-arg",
            f"BUILD_GO_JOBS={args.jobs}",
            "--push" if args.push else "--load",
        ]
        if image.target:
            command.extend(["--target", image.target])
        command.append(".")
        print(shlex.join(command), flush=True)
        if not args.print:
            result = subprocess.run(command, cwd=ROOT)
            if result.returncode:
                return result.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

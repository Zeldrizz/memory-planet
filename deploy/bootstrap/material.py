"""Create the PKI and credentials referenced by the application and store charts."""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import subprocess
import uuid
from dataclasses import dataclass
from pathlib import Path

from files import read, write

APPLICATIONS = (
    "identity",
    "memories",
    "media",
    "discovery",
    "archives",
    "web-bff",
    "privacy-journal",
)
DATABASES = ("identity", "memories", "media", "discovery", "archives")
APP_NAMESPACE = "memoryplanet-app"
DATA_NAMESPACE = "memoryplanet-data"
MANAGER = "memoryplanet-bootstrap"
ANNOTATION = "memoryplanet.io/bootstrap-id"


@dataclass(frozen=True)
class Certificate:
    secret: str
    namespace: str
    identity: str
    dns: tuple[str, ...] = ()
    usages: tuple[str, ...] = ("clientAuth", "serverAuth")


CERTIFICATES = tuple(
    Certificate(
        f"{name}-tls",
        APP_NAMESPACE,
        name,
        (name, f"{name}.{APP_NAMESPACE}.svc.cluster.local", "localhost"),
    )
    for name in APPLICATIONS
) + (
    Certificate(
        "postgres-server-tls",
        DATA_NAMESPACE,
        "postgres",
        ("postgres", f"*.{DATA_NAMESPACE}.svc.cluster.local", "localhost"),
        ("serverAuth",),
    ),
    Certificate(
        "nats-client-tls",
        DATA_NAMESPACE,
        "nats",
        (
            "nats",
            f"nats.{DATA_NAMESPACE}.svc.cluster.local",
            f"*.nats-headless.{DATA_NAMESPACE}.svc.cluster.local",
            "localhost",
        ),
    ),
    Certificate(
        "nats-route-tls",
        DATA_NAMESPACE,
        "nats-route",
        (f"*.nats-headless.{DATA_NAMESPACE}.svc.cluster.local", "localhost"),
    ),
    Certificate(
        "nats-operator-tls", DATA_NAMESPACE, "operator", usages=("clientAuth",)
    ),
    Certificate(
        "redis-server-tls",
        DATA_NAMESPACE,
        "redis",
        ("redis", f"*.redis-headless.{DATA_NAMESPACE}.svc.cluster.local", "localhost"),
    ),
    Certificate(
        "redis-operator-tls", DATA_NAMESPACE, "redis-operator", usages=("clientAuth",)
    ),
    Certificate(
        "redis-exporter-tls", DATA_NAMESPACE, "redis-exporter", usages=("clientAuth",)
    ),
)


def openssl(binary: str, *arguments: str) -> bytes:
    result = subprocess.run([binary, *arguments], capture_output=True, timeout=30)
    if result.returncode:
        # OpenSSL diagnostics may contain private paths or key material.
        raise ValueError("certificate generation or verification failed")
    return result.stdout


def object_secret(
    name: str,
    namespace: str,
    values: dict[str, bytes | str],
    metadata: dict,
    kind: str = "Opaque",
) -> dict:
    return {
        "apiVersion": "v1",
        "kind": "Secret",
        "type": kind,
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {
                "app.kubernetes.io/part-of": "memoryplanet",
                "app.kubernetes.io/managed-by": MANAGER,
                "memoryplanet.io/environment": metadata["environment"],
            },
            "annotations": {ANNOTATION: metadata["bootstrap_id"]},
        },
        "data": {
            key: base64.b64encode(
                value.encode() if isinstance(value, str) else value
            ).decode()
            for key, value in values.items()
        },
    }


def keyring() -> dict:
    return {
        "Current": "initial",
        "Keys": {"initial": base64.b64encode(secrets.token_bytes(32)).decode()},
    }


def certificate_files(state: Path, binary: str, metadata: dict) -> list[dict]:
    authority = state / "authority"
    authority.mkdir(mode=0o700)
    ca, private = authority / "ca.crt", authority / "ca.key"
    openssl(
        binary,
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-noenc",
        "-days",
        "3650",
        "-subj",
        f"/CN=Memory Planet {metadata['environment']} workload CA",
        "-keyout",
        str(private),
        "-out",
        str(ca),
        "-addext",
        "basicConstraints=critical,CA:TRUE,pathlen:0",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-addext",
        "subjectKeyIdentifier=hash",
    )
    result = [
        object_secret("workload-ca", DATA_NAMESPACE, {"ca.crt": read(ca)}, metadata)
    ]
    for profile in CERTIFICATES:
        result.append(
            issue_certificate(
                state / "certificates" / profile.secret,
                ca,
                private,
                binary,
                profile,
                metadata,
            )
        )

    return result


def issue_certificate(
    target: Path,
    ca: Path,
    private: Path,
    binary: str,
    profile: Certificate,
    metadata: dict,
) -> dict:
    """Issue one leaf without copying the offline authority into a workload bundle."""
    target.mkdir(mode=0o700, parents=True)
    cert, key = target / "tls.crt", target / "tls.key"
    csr, extensions = target / "request.pem", target / "extensions.conf"
    names = [f"DNS:{value}" for value in profile.dns]
    names.extend(
        (
            f"URI:spiffe://memoryplanet.local/service/{profile.identity}",
            f"email:{profile.identity}@memoryplanet.local",
        )
    )
    if "localhost" in profile.dns:
        names.append("IP:127.0.0.1")
    write(
        extensions,
        "\n".join(
            (
                "basicConstraints=critical,CA:FALSE",
                "keyUsage=critical,digitalSignature",
                "extendedKeyUsage=" + ",".join(profile.usages),
                "subjectAltName=" + ",".join(names),
                "",
            )
        ),
    )
    openssl(
        binary,
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:prime256v1",
        "-noenc",
        "-subj",
        f"/CN={profile.identity}",
        "-keyout",
        str(key),
        "-out",
        str(csr),
    )
    openssl(
        binary,
        "x509",
        "-req",
        "-in",
        str(csr),
        "-CA",
        str(ca),
        "-CAkey",
        str(private),
        "-set_serial",
        "0x" + secrets.token_hex(16),
        "-days",
        "365",
        "-extfile",
        str(extensions),
        "-out",
        str(cert),
    )
    csr.unlink()
    extensions.unlink()
    return object_secret(
        profile.secret,
        profile.namespace,
        {"tls.crt": read(cert), "tls.key": read(key), "ca.crt": read(ca)},
        metadata,
        "kubernetes.io/tls",
    )


def application_keys(state: Path, binary: str, metadata: dict) -> list[dict]:
    journal = keyring()
    signing = state / "identity-signing.pem"
    openssl(binary, "genpkey", "-algorithm", "ED25519", "-out", str(signing))
    values = {
        "identity": {
            "keys.json": json.dumps(
                {"journal": journal, "csrf": keyring(), "mail": keyring()}
            ),
            "signing-key.pem": read(signing),
        },
        "memories": {
            "keys.json": json.dumps({"journal": journal, "cursor": keyring()})
        },
        "media": {"keys.json": json.dumps({"journal": journal})},
        "web-bff": {"cursor.json": json.dumps(keyring())},
    }
    return [
        object_secret(f"{name}-keys", APP_NAMESPACE, keys, metadata)
        for name, keys in values.items()
    ]


def store_credentials(metadata: dict) -> list[dict]:
    result = []
    for owner in DATABASES:
        for purpose in ("runtime", "migration", "admin"):
            role = "postgres" if purpose == "admin" else f"mp_{owner}_{purpose}"
            result.append(
                object_secret(
                    f"db-{owner}-{purpose}",
                    DATA_NAMESPACE,
                    {"username": role, "password": secrets.token_urlsafe(32)},
                    metadata,
                    "kubernetes.io/basic-auth",
                )
            )
    passwords = {
        f"{name}-password": secrets.token_urlsafe(32)
        for name in ("discovery", "operator", "replicator", "health", "exporter")
    }
    passwords["exporter-passwords.json"] = json.dumps(
        {"rediss://exporter@localhost:6379": passwords["exporter-password"]}
    )
    result.append(
        object_secret("redis-credentials", DATA_NAMESPACE, passwords, metadata)
    )
    result.append(
        object_secret(
            "discovery-keys",
            APP_NAMESPACE,
            {
                "redis-password": passwords["discovery-password"],
                "redis-cache-key": secrets.token_hex(32),
            },
            metadata,
        )
    )
    return result


def inventory() -> set[tuple[str, str]]:
    expected = {(profile.namespace, profile.secret) for profile in CERTIFICATES}
    expected.add((DATA_NAMESPACE, "workload-ca"))
    expected.update(
        (DATA_NAMESPACE, f"db-{owner}-{purpose}")
        for owner in DATABASES
        for purpose in ("runtime", "migration", "admin")
    )
    expected.update(
        (APP_NAMESPACE, f"{name}-keys")
        for name in ("identity", "memories", "media", "web-bff", "discovery")
    )
    expected.add((DATA_NAMESPACE, "redis-credentials"))
    return expected


def generate(state: Path, environment: str, binary: str) -> dict:
    if environment not in {"dev", "prod"}:
        raise ValueError("bootstrap environment must be dev or prod")
    metadata = {
        "format": 1,
        "environment": environment,
        "bootstrap_id": str(uuid.uuid4()),
        "recovery_epoch": str(uuid.uuid4()),
        "signing_key_id": "identity-initial",
    }
    resources = certificate_files(state, binary, metadata)
    resources.extend(application_keys(state, binary, metadata))
    resources.extend(store_credentials(metadata))
    write(
        state / "secrets.json",
        json.dumps({"apiVersion": "v1", "kind": "List", "items": resources}, indent=2)
        + "\n",
    )
    # Recovery epoch is public configuration, but must be stable across retries.
    write(
        state / "data-values.json",
        json.dumps({"nats": {"recoveryEpoch": metadata["recovery_epoch"]}}, indent=2)
        + "\n",
    )
    metadata["files"] = {
        str(path.relative_to(state)): hashlib.sha256(read(path)).hexdigest()
        for path in state.rglob("*")
        if path.is_file()
    }
    write(state / "state.json", json.dumps(metadata, indent=2) + "\n")
    return metadata


def validate(state: Path, environment: str, binary: str) -> tuple[dict, list[dict]]:
    metadata = json.loads(read(state / "state.json"))
    if (
        not isinstance(metadata, dict)
        or metadata.keys()
        != {
            "format",
            "environment",
            "bootstrap_id",
            "recovery_epoch",
            "signing_key_id",
            "files",
        }
        or type(metadata["format"]) is not int
        or metadata["format"] != 1
        or metadata["environment"] != environment
    ):
        raise ValueError(
            "bootstrap state does not belong to this environment or format"
        )
    for name in ("bootstrap_id", "recovery_epoch"):
        if (
            not isinstance(metadata[name], str)
            or str(uuid.UUID(metadata[name])) != metadata[name]
            or uuid.UUID(metadata[name]).int == 0
        ):
            raise ValueError("invalid bootstrap identity")
    if (
        not isinstance(metadata["signing_key_id"], str)
        or not metadata["signing_key_id"]
        or any(c in metadata["signing_key_id"] for c in "\r\n\x00")
    ):
        raise ValueError("invalid delegation signing key identifier")
    expected_files = {
        "authority/ca.crt",
        "authority/ca.key",
        "identity-signing.pem",
        "secrets.json",
        "data-values.json",
    }
    expected_files.update(
        f"certificates/{profile.secret}/{name}"
        for profile in CERTIFICATES
        for name in ("tls.crt", "tls.key")
    )
    if (
        not isinstance(metadata["files"], dict)
        or set(metadata["files"]) != expected_files
    ):
        raise ValueError("bootstrap file inventory is incomplete")
    for relative, digest in metadata["files"].items():
        path = Path(relative)
        if any((state / parent).is_symlink() for parent in path.parents):
            raise ValueError("bootstrap state must not contain symbolic links")
        if (
            path.is_absolute()
            or ".." in path.parts
            or hashlib.sha256(read(state / path)).hexdigest() != digest
        ):
            raise ValueError(
                "bootstrap files changed or are incomplete; restore the original state"
            )
    bundle = json.loads(read(state / "secrets.json"))
    if (
        not isinstance(bundle, dict)
        or bundle.keys() != {"apiVersion", "kind", "items"}
        or bundle["kind"] != "List"
        or bundle["apiVersion"] != "v1"
        or not isinstance(bundle["items"], list)
    ):
        raise ValueError("invalid bootstrap secret bundle")
    resources = bundle["items"]
    if not all(
        isinstance(item, dict) and isinstance(item.get("metadata"), dict)
        for item in resources
    ):
        raise ValueError("invalid bootstrap secret metadata")
    actual = {
        (item["metadata"]["namespace"], item["metadata"]["name"]) for item in resources
    }
    if actual != inventory() or len(actual) != len(resources):
        raise ValueError("unexpected bootstrap secret inventory")
    for item in resources:
        if (
            item["kind"] != "Secret"
            or item["metadata"]["annotations"].get(ANNOTATION)
            != metadata["bootstrap_id"]
            or item["metadata"]["labels"].get("memoryplanet.io/environment")
            != environment
        ):
            raise ValueError("secret metadata does not match the bootstrap state")
    ca = state / "authority/ca.crt"
    openssl(binary, "verify", "-CAfile", str(ca), str(ca))
    openssl(binary, "x509", "-in", str(ca), "-checkend", str(366 * 86400), "-noout")
    if openssl(binary, "x509", "-in", str(ca), "-pubkey", "-noout") != openssl(
        binary, "pkey", "-in", str(state / "authority/ca.key"), "-pubout"
    ):
        raise ValueError("bootstrap CA does not match its private key")
    for profile in CERTIFICATES:
        target = state / "certificates" / profile.secret
        cert, key = target / "tls.crt", target / "tls.key"
        for purpose in profile.usages:
            openssl(
                binary,
                "verify",
                "-CAfile",
                str(ca),
                "-purpose",
                "sslclient" if purpose == "clientAuth" else "sslserver",
                str(cert),
            )
        openssl(
            binary,
            "verify",
            "-CAfile",
            str(ca),
            "-verify_email",
            f"{profile.identity}@memoryplanet.local",
            str(cert),
        )
        if profile.dns:
            hostname = profile.dns[0].replace("*.", "node.", 1)
            openssl(
                binary,
                "verify",
                "-CAfile",
                str(ca),
                "-verify_hostname",
                hostname,
                str(cert),
            )
        openssl(
            binary, "x509", "-in", str(cert), "-checkend", str(30 * 86400), "-noout"
        )
        if openssl(binary, "x509", "-in", str(cert), "-pubkey", "-noout") != openssl(
            binary, "pkey", "-in", str(key), "-pubout"
        ):
            raise ValueError("workload certificate does not match its private key")
    return metadata, resources

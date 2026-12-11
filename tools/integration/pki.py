"""Short-lived mTLS identities for isolated integration dependencies."""

import os
import secrets
import subprocess
import tempfile
from pathlib import Path

WORKLOADS = (
    "identity",
    "memories",
    "media",
    "discovery",
    "archives",
    "web-bff",
    "privacy-journal",
    "journal-replica-ru-6",
    "journal-replica-ru-1",
    "operator",
    "nats",
    "postgres",
    "redis",
    "redis-exporter",
)


def private_write(path: Path, value: str, *, replace: bool = False) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = None
    if replace:
        fd, temporary = tempfile.mkstemp(prefix=".updating-", dir=path.parent)
    else:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w") as output:
            output.write(value)
            output.flush()
            os.fsync(output.fileno())
        if temporary is not None:
            os.replace(temporary, path)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if temporary is not None and os.path.exists(temporary):
            os.unlink(temporary)


def openssl(*arguments: str) -> bytes:
    result = subprocess.run(
        [os.environ.get("MP_TEST_OPENSSL", "openssl"), *arguments],
        capture_output=True,
        check=False,
    )
    if result.returncode:
        # Arguments may name private files; never print raw command output.
        raise RuntimeError("certificate generation or verification failed")
    return result.stdout


def certificates(state: Path, *, key_algorithm: str = "ed25519") -> None:
    algorithms = {
        "ed25519": ["ed25519"],
        "ec-p256": ["ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"],
    }
    if key_algorithm not in algorithms:
        raise ValueError("unsupported fixture certificate key algorithm")
    key_options = algorithms[key_algorithm]
    pki = state / "pki"
    authority = pki / "authority"
    authority.mkdir(parents=True, mode=0o700, exist_ok=True)
    ca, key = authority / "ca.pem", authority / "ca.key"
    if ca.exists() != key.exists():
        raise RuntimeError("incomplete CA; preserve files and recover explicitly")
    if not ca.exists():
        openssl(
            "req",
            "-x509",
            "-newkey",
            *key_options,
            "-noenc",
            "-days",
            "30",
            "-subj",
            "/CN=Memory Planet integration CA",
            "-keyout",
            str(key),
            "-out",
            str(ca),
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
    openssl("x509", "-in", str(ca), "-checkend", "86400", "-noout")
    for workload in WORKLOADS:
        directory = pki / workload
        directory.mkdir(mode=0o700, exist_ok=True)
        cert, private = directory / "cert.pem", directory / "key.pem"
        if cert.exists() != private.exists():
            raise RuntimeError(
                f"incomplete certificate for {workload}; recover explicitly"
            )
        if not cert.exists():
            csr, extensions = directory / "request.pem", directory / "extensions.conf"
            private_write(
                extensions,
                "\n".join(
                    [
                        "basicConstraints=critical,CA:FALSE",
                        "keyUsage=critical,digitalSignature",
                        "extendedKeyUsage=serverAuth,clientAuth",
                        "subjectAltName="
                        + ",".join(
                            f"DNS:{name}"
                            for name in [
                                workload,
                                "localhost",
                            ]
                        )
                        + ",IP:127.0.0.1,"
                        f"URI:spiffe://memoryplanet.local/service/{workload},email:{workload}@memoryplanet.local",
                        "",
                    ]
                ),
                replace=True,
            )
            openssl(
                "req",
                "-new",
                "-newkey",
                *key_options,
                "-noenc",
                "-subj",
                f"/CN={workload}",
                "-keyout",
                str(private),
                "-out",
                str(csr),
            )
            openssl(
                "x509",
                "-req",
                "-in",
                str(csr),
                "-CA",
                str(ca),
                "-CAkey",
                str(key),
                "-set_serial",
                "0x" + secrets.token_hex(16),
                "-days",
                "2",
                "-extfile",
                str(extensions),
                "-out",
                str(cert),
            )
            csr.unlink()
            extensions.unlink()
        openssl("verify", "-CAfile", str(ca), str(cert))
        openssl("x509", "-in", str(cert), "-checkend", "86400", "-noout")
        certificate_public = openssl("x509", "-in", str(cert), "-pubkey", "-noout")
        key_public = openssl("pkey", "-in", str(private), "-pubout")
        if certificate_public != key_public:
            raise RuntimeError(f"certificate/key mismatch for {workload}")
        private_write(directory / "ca.pem", ca.read_text(), replace=True)

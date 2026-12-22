"""Сертификаты локальных входов Envoy. Ключи других сервисов в под не попадают."""

import os
import tempfile
from pathlib import Path

from files import directory, read, sync_directory, sync_tree
from material import (
    APPLICATIONS,
    APP_NAMESPACE,
    Certificate,
    issue_certificate,
    object_secret,
    openssl,
)


def certificates(state: Path, binary: str, metadata: dict) -> list[dict]:
    """Вызывается под блокировкой проверенного каталога prepare.py."""
    ca = state / "authority/ca.crt"
    target = state / "rpc"
    profiles = [
        Certificate(
            f"rpc-{name}-tls",
            APP_NAMESPACE,
            name,
            (f"{name}.rpc.internal",),
            ("serverAuth",),
        )
        for name in APPLICATIONS
        if name != "web-bff"
    ]
    if not target.exists():
        # Новые ключи хранятся отдельно от исходного набора сертификатов.
        with tempfile.TemporaryDirectory(dir=state) as work:
            pending = Path(work) / "rpc"
            for profile in profiles:
                issue_certificate(
                    pending / profile.secret,
                    ca,
                    state / "authority/ca.key",
                    binary,
                    profile,
                    metadata,
                )
            sync_tree(pending)
            os.rename(pending, target)
            sync_directory(state)

    directory(target)
    result = []
    for profile in profiles:
        folder = target / profile.secret
        directory(folder)
        cert, key = folder / "tls.crt", folder / "tls.key"
        data = {"tls.crt": read(cert), "tls.key": read(key), "ca.crt": read(ca)}
        openssl(
            binary,
            "verify",
            "-CAfile",
            str(ca),
            "-purpose",
            "sslserver",
            "-verify_hostname",
            profile.dns[0],
            str(cert),
        )
        openssl(binary, "x509", "-in", str(cert), "-checkend", "2592000", "-noout")
        public = openssl(binary, "x509", "-in", str(cert), "-pubkey", "-noout")
        if public != openssl(binary, "pkey", "-in", str(key), "-pubout"):
            raise ValueError(f"Ключ не соответствует сертификату {profile.secret}")
        usage = openssl(
            binary, "x509", "-in", str(cert), "-noout", "-ext", "extendedKeyUsage"
        )
        san = openssl(
            binary, "x509", "-in", str(cert), "-noout", "-ext", "subjectAltName"
        )
        names = {s.strip() for s in san.decode().partition("\n")[2].split(",")}
        expected = {
            f"DNS:{profile.dns[0]}",
            f"URI:spiffe://memoryplanet.local/service/{profile.identity}",
            f"email:{profile.identity}@memoryplanet.local",
        }
        purpose = usage.splitlines()[-1].strip()
        if names != expected or purpose != b"TLS Web Server Authentication":
            raise ValueError(f"Неверное назначение сертификата {profile.secret}")
        result.append(
            object_secret(
                profile.secret, APP_NAMESPACE, data, metadata, "kubernetes.io/tls"
            )
        )
    return result

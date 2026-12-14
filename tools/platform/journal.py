"""Check the rendered regional writer, retained authority and TLS-only exposure."""


def validate(parsed: list[dict], region: str) -> None:
    states = [item for item in parsed if item["kind"] == "StatefulSet"]
    if len(states) != 1:
        raise ValueError("a regional journal must have exactly one StatefulSet")
    state = states[0]["spec"]
    pod = state["template"]["spec"]
    if (
        state["replicas"] != 1
        or state["persistentVolumeClaimRetentionPolicy"]
        != {
            "whenDeleted": "Retain",
            "whenScaled": "Retain",
        }
        or pod["automountServiceAccountToken"]
    ):
        raise ValueError("a journal volume must have one writer and retained claims")
    if (
        state["template"]["metadata"]["annotations"].get("sidecar.istio.io/inject")
        != "false"
    ):
        raise ValueError("replica mTLS must terminate in the application")
    security = pod["securityContext"]
    if security.get("fsGroupChangePolicy") != "OnRootMismatch":
        raise ValueError("restart must not recursively chown an annual file journal")
    (container,) = pod["containers"]
    env = {item["name"]: item["value"] for item in container["env"]}
    if (
        env.get("MP_JOURNAL_MODE") != "replica"
        or env.get("MP_JOURNAL_DIR") != "/var/lib/journal/records"
        or container.get("envFrom")
    ):
        raise ValueError(
            "replicas must not receive application/coordinator credentials"
        )
    if (
        region == "ru-1"
        and pod["nodeSelector"]["topology.kubernetes.io/zone"] != "ru-1a"
    ):
        raise ValueError("the ru-1 volume has the wrong failure domain")
    (claim,) = state["volumeClaimTemplates"]
    if (
        claim["spec"]["accessModes"] != ["ReadWriteOnce"]
        or claim["spec"]["storageClassName"] != "fast-retain"
    ):
        raise ValueError(
            "journal authority requires an exclusive retained Cinder volume"
        )
    public = [
        item["spec"]
        for item in parsed
        if item["kind"] == "Service" and item["spec"].get("type") == "LoadBalancer"
    ]
    if len(public) != 1 or public[0]["ports"] != [
        {"name": "replica-tls", "port": 443, "targetPort": "replica", "protocol": "TCP"}
    ]:
        raise ValueError("only mTLS may be exposed by the regional load balancer")
    monitors = [item["spec"] for item in parsed if item["kind"] == "ServiceMonitor"]
    if len(monitors) != 1 or monitors[0]["endpoints"][0]["port"] != "diagnostics":
        raise ValueError("the replica needs a private diagnostics scrape target")

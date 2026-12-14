"""Сверка контрактов и бюджетов с маршрутами, которые действительно собрал Helm."""

import json
import re
from functools import lru_cache
from pathlib import Path

import yaml


def select(objects, kind, name):
    (obj,) = [
        item
        for item in objects
        if item["kind"] == kind and item["metadata"]["name"] == name
    ]
    return obj["spec"]


@lru_cache
def contracts(root: Path):
    text = (root / "docs/2-architecture.md").read_text()
    budgets = {
        link: (name, int(count), int(timeout), int(pause), int(limit))
        for link, name, count, timeout, pause, limit in re.findall(
            r"^\| (\d+[a-z])\s+— (\w+) \| синхронно \| (\d+) / (\d+) / (\d+) \| .*? ≤ (\d+) \|$",
            text,
            re.MULTILINE,
        )
    }
    paths = {}
    result = {}
    for link, op, api in re.findall(
        r"^\| (\d+[a-z]) \| [^|]+ \| HTTPS [^|]* \| `(\w+)`[^|]+?\.\./api/([\w-]+)\.openapi\.yaml",
        text,
        re.MULTILINE,
    ):
        if api == "photon":
            continue
        if api not in paths:
            raw = (root / "api" / f"{api}.openapi.yaml").read_text()
            spec = yaml.load(raw, Loader=yaml.CSafeLoader)
            paths[api] = {
                value["operationId"]: (method.upper(), path)
                for path, methods in spec["paths"].items()
                for method, value in methods.items()
                if isinstance(value, dict) and "operationId" in value
            }
        name, count, timeout, pause, limit = budgets[link]
        if name != op or count * timeout + (count - 1) * pause > limit:
            raise ValueError(f"{link}: операция или попытки расходятся с BUDGET")
        result[link] = (api, *paths[api][op], count, timeout, pause, limit)
    if len(result) != 41:
        raise ValueError("В CONTRACTS ожидалась 41 связь через Istio")
    return result


def check_routes(root, manifests):
    entries = contracts(root)
    for link, (api, method, path, count, timeout, pause, limit) in entries.items():
        public = api == "web-bff"
        name = "memoryplanet-public" if public else f"rpc-{api}"
        service = select(manifests, "VirtualService", name)
        (route,) = [row for row in service["http"] if row["name"] == f"op-{link}"]
        uri = {"exact": path}
        if "{id}" in path:
            uri = {"regex": "^" + path.replace("{id}", "[^/]+") + "$"}
        destination = route["route"][0]["destination"]
        host = (
            "web-bff.memoryplanet-app.svc.cluster.local"
            if public
            else f"{api}.rpc.internal"
        )
        retries = {"attempts": count - 1}
        if count > 1:
            retries.update(
                perTryTimeout=f"{timeout}ms",
                backoff=f"{pause or 25}ms",
                retryOn="503,504,connect-failure,reset,refused-stream",
                retryIgnorePreviousHosts=False,
            )
        callers = {
            "23a": {"memories-worker", "memories"},
            "25a": {"identity-worker", "identity"},
            "26a": {"media-control", "media"},
        }
        sources = {
            match.get("sourceLabels", {}).get("app.kubernetes.io/name")
            for match in route["match"]
        }
        if (
            route["timeout"] != f"{limit}ms"
            or route["retries"] != retries
            or destination
            != {"host": host, "port": {"number": 8080 if public else 18080}}
            or callers.get(link, {None}) != sources
            or any(
                m["uri"] != uri or m["method"] != {"exact": method}
                for m in route["match"]
            )
        ):
            raise ValueError(f"{name}/op-{link}: маршрут не соответствует контракту")
    for item in manifests:
        if item["kind"] == "VirtualService":
            for route in item["spec"]["http"]:
                if route["name"] != "op-23a" and route["retries"] != {"attempts": 0}:
                    raise ValueError(f"Лишний повтор в {route['name']}")


def check_scrape(platform, manifests, monitoring):
    prometheus = next(item["spec"] for item in platform if item["kind"] == "Prometheus")
    for prefix in ("serviceMonitor", "podMonitor", "rule"):
        for suffix in ("Selector", "NamespaceSelector"):
            if prometheus.get(prefix + suffix) != {}:
                raise ValueError(f"Изменилась область поиска {prefix}")
    gateway = select(platform, "Deployment", "istio-ingressgateway")["template"]
    gateway_labels = gateway["metadata"]["labels"]
    ports = [port for c in gateway["spec"]["containers"] for port in c.get("ports", [])]
    if not any(
        p["name"] == "http-envoy-prom" and p["containerPort"] == 15090 for p in ports
    ):
        raise ValueError("Шлюз не публикует порт метрик Envoy")
    if not monitoring or any(
        item["metadata"]["namespace"] != "monitoring"
        or item["kind"] not in {"PodMonitor", "PrometheusRule"}
        for item in monitoring
    ):
        raise ValueError("Состав monitoring расходится с областью доставки Argo CD")
    buckets = gateway["metadata"]["annotations"][
        "sidecar.istio.io/statsHistogramBuckets"
    ]
    telemetry = select(manifests, "Telemetry", "memoryplanet-scenarios")
    if (
        700 not in json.loads(buckets)["istio"]
        or not telemetry["selector"]["matchLabels"].items() <= gateway_labels.items()
        or not select(manifests, "Gateway", "memoryplanet-public")["selector"].items()
        <= gateway_labels.items()
    ):
        raise ValueError("Порог или метки шлюза расходятся с настройками S2C")
    pods = [
        item["spec"]["template"]
        for item in manifests
        if item["kind"] == "Deployment"
        and item["metadata"]["namespace"] == "memoryplanet-app"
    ]
    for name, namespace, targets, origin in [
        ("gateway", "istio-ingress", [gateway], "ingress"),
        ("sidecars", "memoryplanet-app", pods, "sidecar"),
    ]:
        monitor = select(monitoring, "PodMonitor", "memoryplanet-" + name)
        (endpoint,) = monitor["podMetricsEndpoints"]
        labels = monitor["selector"]["matchLabels"]
        if (
            monitor["namespaceSelector"]["matchNames"] != [namespace]
            or endpoint["port"] != "http-envoy-prom"
            or endpoint["path"] != "/stats/prometheus"
            or endpoint["interval"] != "15s"
            or endpoint["relabelings"]
            != [{"targetLabel": "mp_origin", "replacement": origin}]
            or any(
                not labels.items() <= pod["metadata"]["labels"].items()
                for pod in targets
            )
            or any(
                pod["metadata"]["annotations"]["prometheus.istio.io/merge-metrics"]
                != "false"
                for pod in targets
            )
        ):
            raise ValueError(f"Не совпадают настройки сбора метрик {name}")
    for pod in pods:
        name = pod["metadata"]["labels"]["app.kubernetes.io/name"]
        ports = select(manifests, "Service", name + "-diagnostics")["ports"]
        if not any(
            port["name"] == "http-metrics" and port["port"] == 9090 for port in ports
        ):
            raise ValueError(f"{name}: нет порта диагностики")

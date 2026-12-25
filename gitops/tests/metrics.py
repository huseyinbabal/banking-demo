"""Kafka, PostgreSQL ve servis ölçümlerinin Prometheus'a geldiğini gösterir (SPEC 22.3.12).

Kullanım: python3 gitops/tests/metrics.py
"""

import sys
import urllib.parse
from subprocess import DEVNULL, Popen

from resilience import CONTEXT, wait
from traces import PORT, count, grafana

CHECKS = {
    "ölçümü toplanan Kafka düğümü": ('sum(up{job="monitoring/kafka",pod=~"kafka-node-.*"})', 3),
    "gelen mesaj sayacını veren düğüm": (
        "count(count by (pod) (kafka_server_brokertopicmetrics_messagesinpersec_total))", 3,
    ),
    "gecikmesi görünen notification topic'i": (
        'count(count by (topic) (kafka_consumergroup_lag{consumergroup="notification"}))', 2,
    ),
    "ölçümü toplanan PostgreSQL kopyası": ('sum(up{job="monitoring/postgres"})', 3),
    "bir replikaya WAL gönderen PostgreSQL primary'si": (
        "count(cnpg_pg_replication_streaming_replicas > 0)", 1,
    ),
    # transfer ve account üçer, diğerleri birer kopya.
    "ölçümü toplanan servis pod'u": ('sum(up{job="monitoring/services"})', 10),
    "JVM ölçümü gelen servis": ("count(count by (service) (jvm_threads_live_threads))", 6),
    "bağlantı havuzu görünen servis": ("count(count by (service) (hikaricp_connections_max))", 6),
    "sonuç sayacı veren transfer pod'u": ("count(count by (pod) (bank_results_total))", 3),
}  # fmt: skip


def missing(counts):
    """Beklenenden az çıkanlar."""
    return [
        f"{name}: {counts[name]:g}, beklenen {expected}"
        for name, (_, expected) in CHECKS.items()
        if counts[name] < expected
    ]


def prometheus(query):
    path = "/api/datasources/proxy/uid/prometheus/api/v1/query?"
    return count(grafana(path + urllib.parse.urlencode({"query": query})))


def main():
    forward = Popen(
        ["kubectl", "--context", CONTEXT, "-n", "monitoring", "port-forward",
         "svc/monitoring-grafana", f"{PORT}:80"], stdout=DEVNULL, stderr=DEVNULL,
    )  # fmt: skip
    try:
        wait("Grafana'ya bağlantı", lambda: grafana("/api/health"), 20)
        found = missing({name: prometheus(query) for name, (query, _) in CHECKS.items()})
    finally:
        forward.terminate()
    print("\n".join(f"HATA: {problem}" for problem in found) or "TAMAM: ölçümler geliyor")
    sys.exit(1 if found else 0)


if __name__ == "__main__":
    main()

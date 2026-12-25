"""Kapanan servisin alarmının Slack'e gittiğini ve açılınca düzeldiğini gösterir (SPEC 22.3.13).

Kullanım: python3 gitops/tests/alerts.py

stock'u kapatır, alarm gönderilince geri açar. Bir alarmın yanıp sönmesi yaklaşık beş dakika sürer.
"""

import json
import sys

from resilience import kubectl as testing
from resilience import wait

SERVICE = "stock"
PAUSE = "kustomize.toolkit.fluxcd.io/reconcile"
PROXY = "/api/v1/namespaces/monitoring/services/monitoring-alertmanager:9093/proxy"


def sent(metrics):
    """Slack'e giden ve gidemeyen bildirim sayısı."""
    totals = {"alertmanager_notifications_total": 0, "alertmanager_notifications_failed_total": 0}
    for line in metrics.splitlines():
        name = line.split("{")[0]
        if name in totals and 'integration="slack"' in line:
            totals[name] += int(float(line.split()[-1]))
    return tuple(totals.values())


def notifications():
    return sent(testing("get", "--raw", f"{PROXY}/metrics"))


def is_firing():
    alerts = json.loads(testing("get", "--raw", f"{PROXY}/api/v2/alerts?receiver=slack"))
    return any(
        a["labels"]["alertname"] == "ServiceDown" and a["labels"].get("deployment") == SERVICE
        for a in alerts
    )


def scale(replicas):
    testing("scale", "deployment", SERVICE, f"--replicas={replicas}")


def main():
    replicas = json.loads(testing("get", "deployment", SERVICE, "-o", "json"))["spec"]["replicas"]
    before, failed = notifications()
    # Flux kapatılan servisi geri açmasın.
    testing("annotate", "deployment", SERVICE, f"{PAUSE}=disabled", "--overwrite")
    try:
        scale(0)
        wait("alarm Slack'e gönderildi", lambda: is_firing() and notifications()[0] > before, 240)
        fired = notifications()[0]
        scale(replicas)
        wait("alarm bitti", lambda: not is_firing(), 180)
        wait("düzeldi mesajı gönderildi", lambda: notifications()[0] > fired, 240)
    finally:
        scale(replicas)
        testing("annotate", "deployment", SERVICE, f"{PAUSE}-")
    if notifications()[1] > failed:
        sys.exit("Slack bazı bildirimleri almadı: Alertmanager'ın loguna bak")
    print("Slack'e alarm ve düzeldi mesajı gitti")


if __name__ == "__main__":
    main()

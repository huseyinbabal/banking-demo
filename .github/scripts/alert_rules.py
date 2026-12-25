"""Alarm kurallarını ve Slack'e gidecek alarmların seçimini sınar (SPEC 22.3.13).

Kullanım: python3 .github/scripts/alert_rules.py
Gerekenler: yq ve Docker. Kurallar gitops/monitoring/monitoring.yaml'dan okunur; araçların sürümü
kümede çalışanla aynıdır.
"""

import json
import shutil
import sys
import tempfile
from pathlib import Path

from validate_manifests import parse, run

MONITORING = Path("gitops/monitoring/monitoring.yaml")
TESTS = Path(__file__).with_name("alert_rules.yaml")
PROMTOOL = "prom/prometheus:v3.17.0"
AMTOOL = "prom/alertmanager:v0.35.1"
# Etiketler ve alarmın gideceği yer.
ROUTES = [
    ({"alertname": "ServiceDown", "channel": "slack"}, "slack"),
    ({"alertname": "Watchdog", "severity": "none"}, "null"),
    ({"alertname": "NodeClockNotSynchronising", "severity": "warning"}, "null"),
    ({"alertname": "NodeFilesystemSpaceFillingUp", "severity": "critical"}, "null"),
]


def monitoring_values(documents):
    return next(
        d["spec"]["values"]
        for d in documents
        if d["kind"] == "HelmRelease" and d["metadata"]["name"] == "monitoring"
    )


def incomplete(rules):
    """Slack'e gitmeyecek ya da ne yapılacağını söylemeyen alarmlar."""
    return [
        rule["alert"]
        for rule in rules
        if rule.get("labels", {}).get("channel") != "slack"
        or not all(rule.get("annotations", {}).get(name) for name in ("summary", "description"))
    ]


def main():
    values = monitoring_values(parse(MONITORING.read_text()))
    groups = values["additionalPrometheusRulesMap"]["banking"]["groups"]
    if names := incomplete([rule for group in groups for rule in group["rules"]]):
        sys.exit(f"Kanalı, özeti ya da açıklaması eksik: {', '.join(names)}")

    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder).resolve()
        folder.chmod(0o755)
        (folder / "rules.yaml").write_text(json.dumps({"groups": groups}))
        (folder / "alertmanager.yaml").write_text(json.dumps(values["alertmanager"]["config"]))
        shutil.copy(TESTS, folder / "tests.yaml")

        def tool(image, name, *arguments):
            mount = ("--volume", f"{folder}:/work:ro", "--workdir", "/work")
            return run("docker", "run", "--rm", *mount, "--entrypoint", name, image, *arguments)

        print(tool(PROMTOOL, "promtool", "test", "rules", "tests.yaml"))
        for labels, receiver in ROUTES:
            matchers = [f"{name}={value}" for name, value in labels.items()]
            command = ("config", "routes", "test", "--config.file=alertmanager.yaml")
            tool(AMTOOL, "amtool", *command, f"--verify.receivers={receiver}", *matchers)
        print(f"{len(ROUTES)} alarmın gideceği yer doğru")


if __name__ == "__main__":
    main()

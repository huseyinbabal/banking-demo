"""Yük sürerken sistemin parçalarını öldürür, sonra paranın ve bildirimlerin tuttuğunu denetler.

Kullanım: python3 gitops/tests/resilience.py [primary] [pods] [primary-x5]   (varsayılan: primary pods)

  primary     PostgreSQL primary'si silinir (AC-89, AC-90)
  pods        bir Kafka düğümü, bir transfer ve bir account pod'u birlikte silinir (AC-91)
  primary-x5  primary beş kez, küme her toparlandığında yeniden silinir

Yükü k6 operatörü üretir (testrun.yaml, load.js): 100 havale ve 20 hisse emri.
"""

import argparse
import json
import subprocess
import sys
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path

# Pod siler; bu yüzden hedef seçilemez (SPEC 22.5).
CONTEXT = "kind-banking-gitops"
NAMESPACE = "testing"

SENDER = "TR760006200000000000001002"
EXPECTED = 120


@dataclass
class Outcome:
    started: dict  # kimlik -> müşterinin gördüğü durum
    paid: set
    captured: set
    held: set
    notified: set
    balance_drop: Decimal
    captured_total: Decimal


def problems(outcome, expected):
    """Tutmayan her şey; boşsa para ve bildirimler tutarlıdır."""
    found = []
    if len(outcome.started) != expected:
        found.append(f"{expected} işlem beklendi, {len(outcome.started)} kayıt var")

    def report(message, ids):
        if ids:
            found.append(f"{message}: {', '.join(sorted(ids))}")

    completed = {id for id, status in outcome.started.items() if status == "COMPLETED"}
    pending = {id for id, status in outcome.started.items() if status == "PENDING"}
    report("sonuçlanmadı", pending)
    report("ödendi ama hesaptan düşmedi", outcome.paid - outcome.captured)
    report("hesaptan düştü ama ödenmedi", outcome.captured - outcome.paid)
    report("müşteriye bildirilen sonuç ödemeyle uyuşmuyor", (completed ^ outcome.paid) - pending)
    report("bloke açıkta kaldı", outcome.held)
    if outcome.balance_drop != outcome.captured_total:
        found.append(
            f"bakiye {outcome.balance_drop} düştü, düşmesi gereken {outcome.captured_total}"
        )
    report("bildirimi yok", set(outcome.started) - outcome.notified)
    return found


def kubectl(*arguments, stdin=None, check=True):
    command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, *arguments]
    result = subprocess.run(command, input=stdin, capture_output=True, text=True)
    if check and result.returncode:
        raise RuntimeError(f"{' '.join(arguments[:4])}: {result.stderr.strip()}")
    return result.stdout


def get(*arguments):
    return json.loads(kubectl("get", *arguments, "-o", "json"))


def wait(what, condition, timeout):
    """Koşulun sonucunu döner. Silinen parçalar cevap vermeyebilir; hata, "henüz değil" sayılır."""
    deadline, last = time.monotonic() + timeout, ""
    while time.monotonic() < deadline:
        try:
            if result := condition():
                return result
        except RuntimeError as error:
            last = f" ({error})"
        time.sleep(1)
    sys.exit(f"HATA: {timeout} saniyede olmadı: {what}{last}")


def primary():
    return get("cluster.postgresql.cnpg.io", "postgres")["status"]["currentPrimary"]


def rows(database, query):
    output = kubectl(
        "exec", primary(), "-c", "postgres", "--", "psql", "-U", "postgres", "-d", database,
        "-v", "ON_ERROR_STOP=1", "-AtF", "|", "-c", query,
    )  # fmt: skip
    return [line.split("|") for line in output.splitlines()]


def balance():
    return Decimal(rows("account", f"SELECT balance FROM account WHERE iban = '{SENDER}'")[0][0])


def started(run):
    query = "SELECT id, status FROM {} WHERE idempotency_key LIKE '" + run + "-%'"
    return dict(rows("transfer", " UNION ALL ".join(map(query.format, ("transfer", "stock_order")))))


def unready():
    """Hazır olmayan parçalar. Silinen pod'un yerine geleni de bekler."""
    cluster = get("cluster.postgresql.cnpg.io", "postgres")
    names = []
    if cluster["status"].get("readyInstances") != cluster["spec"]["instances"]:
        names.append("postgres")
    kafka = [p for p in get("pods", "-l", "strimzi.io/cluster=kafka")["items"]
             if p["metadata"]["name"].startswith("kafka-node-")]  # fmt: skip
    if sum(all(c["ready"] for c in p["status"].get("containerStatuses", [{"ready": False}]))
           for p in kafka) != 3:  # fmt: skip
        names.append("kafka")
    for deployment in get("deployments")["items"]:
        if deployment["status"].get("readyReplicas", 0) < deployment["spec"]["replicas"]:
            names.append(deployment["metadata"]["name"])
    return names


def delete_primary():
    old = primary()
    begin = time.monotonic()
    # CNPG'nin failover denemesi için önerdiği biçim: düzgün kapanmaya vakit bırakmaz.
    kubectl("delete", "pod", old, "--grace-period=1", "--wait=false")
    new = wait("yeni primary", lambda: (name := primary()) != old and name, 120)
    print(f"  {old} silindi, {time.monotonic() - begin:.0f} sn sonra primary {new}")


def delete_primary_five_times():
    for _ in range(5):
        delete_primary()
        wait("üç PostgreSQL kopyası", lambda: "postgres" not in unready(), 300)


def delete_one_of_each():
    pods = ["kafka-node-0"]
    for name in ("transfer", "account"):
        pods.append(get("pods", "-l", f"app.kubernetes.io/name={name}")["items"][0]["metadata"]["name"])
    kubectl("delete", "pod", *pods, "--grace-period=1", "--wait=false")
    print(f"  silindi: {', '.join(pods)}")


SCENARIOS = {
    "primary": (30, delete_primary),
    "pods": (30, delete_one_of_each),
    "primary-x5": (180, delete_primary_five_times),
}


def for_run(spec, run, seconds):
    """Yükün tanımına bu koşunun adını ve süresini yazar; Grafana koşuları adıyla ayırır."""
    values = {"RUN": run, "DURATION_SECONDS": str(seconds)}
    env = [e | {"value": values.get(e["name"], e["value"])} for e in spec["runner"]["env"]]
    return spec | {
        "arguments": spec["arguments"].replace("testid=local", f"testid={run}"),
        "initializer": spec["initializer"] | {"env": env},
        "runner": spec["runner"] | {"env": env},
    }


def start_load(run, seconds):
    kubectl("delete", "testrun", "transfer-load", "--ignore-not-found", "--wait=true")
    wait("eski yükün silinmesi", lambda: not get("pods", "-l", "k6_cr=transfer-load")["items"], 60)
    folder = str(Path(__file__).parent)
    for item in json.loads(kubectl("apply", "--dry-run=client", "-o", "json", "-k", folder))["items"]:
        if item["kind"] == "TestRun":
            item["spec"] = for_run(item["spec"], run, seconds)
        kubectl("apply", "-f", "-", stdin=json.dumps(item))


def load_result():
    """k6 bitince eşikleri tuttuysa "Complete", tutmadıysa "Failed"."""
    for job in get("jobs", "-l", "k6_cr=transfer-load,runner=true")["items"]:
        for condition in job["status"].get("conditions", []):
            if condition["type"] in ("Complete", "Failed") and condition["status"] == "True":
                return condition["type"]
    return None


def collect(run, balance_before):
    transfers = started(run)
    ids = ", ".join(f"'{id}'" for id in transfers) or "NULL"

    def matching(database, query):
        return {row[0] for row in rows(database, query.format(ids))}

    holds = rows("account", f"SELECT transfer_id, state, amount FROM hold WHERE transfer_id IN ({ids})")
    return Outcome(
        started=transfers,
        paid=matching(
            "fastgateway",
            "SELECT transfer_id FROM payment WHERE decision = 'ACCEPTED' AND transfer_id IN ({})",
        )
        | matching(
            "stock", "SELECT order_id FROM stock_order WHERE decision = 'EXECUTED' AND order_id IN ({})"
        ),
        captured={id for id, state, _ in holds if state == "CAPTURED"},
        held={id for id, state, _ in holds if state == "HELD"},
        notified=matching("notification", "SELECT transfer_id FROM notification WHERE transfer_id IN ({})")
        | matching("notification", "SELECT order_id FROM stock_order_notification WHERE order_id IN ({})"),
        balance_drop=balance_before - balance(),
        captured_total=sum((Decimal(a) for _, state, a in holds if state == "CAPTURED"), Decimal(0)),
    )


def run_scenario(name):
    seconds, break_something = SCENARIOS[name]
    run, begin = f"{name}-{int(time.time())}", time.monotonic()
    print(f"\n== {name} ({run})", flush=True)
    wait("başlamadan önce her şeyin hazır olması", lambda: not unready(), 60)
    before = balance()
    start_load(run, seconds)
    wait("yükün başlaması", lambda: len(started(run)) >= 20, 120)
    break_something()
    result = wait("k6'nın bitmesi", load_result, seconds + 420)
    print(f"  k6 bitti: {result}, {time.monotonic() - begin:.0f} sn", flush=True)
    if result == "Failed":
        print(kubectl("logs", "-l", "k6_cr=transfer-load,runner=true", "--tail=40", check=False))
    wait("her parçanın yeniden hazır olması", lambda: not unready(), 300)

    # Bildirim en son oluşur: Debezium'un yeni primary'ye geçmesi gerekir.
    deadline = time.monotonic() + 300
    while (found := problems(outcome := collect(run, before), EXPECTED)) and time.monotonic() < deadline:
        time.sleep(3)
    statuses = sorted(outcome.started.values())
    counts = ", ".join(f"{statuses.count(status)} {status}" for status in sorted(set(statuses)))
    print(f"  {counts}; {len(outcome.paid)} ödeme, {len(outcome.notified)} bildirim")
    found += ["k6 eşikleri tutmadı"] if result == "Failed" else []
    for problem in found:
        print(f"  HATA: {problem}")
    print(f"  {'KIRMIZI' if found else 'YEŞİL'}, {time.monotonic() - begin:.0f} sn", flush=True)
    return not found


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("scenarios", nargs="*", metavar="senaryo", help=", ".join(SCENARIOS))
    names = parser.parse_args().scenarios or ["primary", "pods"]
    if unknown := set(names) - set(SCENARIOS):
        parser.error(f"bilinmeyen senaryo: {', '.join(sorted(unknown))}")
    print(f"Hedef: {CONTEXT} / {NAMESPACE}")
    if not all([run_scenario(name) for name in names]):
        sys.exit(1)


if __name__ == "__main__":
    main()

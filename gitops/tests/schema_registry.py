"""Schema Registry'nin uyumsuz şemayı reddettiğini ve şemaları kaybetmediğini gösterir.

Kullanım: python3 gitops/tests/schema_registry.py

Bir registry pod'unu ve PostgreSQL primary'sini siler. "deneme" grubundaki şema kalır; betik
yeniden çalışınca aynısını kullanır.
"""

import json
import subprocess
import sys

from resilience import CONTEXT, NAMESPACE, delete_primary, get, kubectl, unready, wait

PODS = "app=registry,app.kubernetes.io/component=app"
API = f"/api/v1/namespaces/{NAMESPACE}/services/registry-app-service:8080/proxy/apis/registry/v3"
ARTIFACT = "deneme.events-value"

FIRST = 'syntax = "proto3"; message Deneme { string id = 1; }'
WITH_NEW_FIELD = 'syntax = "proto3"; message Deneme { string id = 1; string note = 2; }'
WITH_CHANGED_TYPE = 'syntax = "proto3"; message Deneme { int64 id = 1; }'


def request(content):
    return {
        "artifactId": ARTIFACT,
        "artifactType": "PROTOBUF",
        "firstVersion": {
            "content": {"content": content, "contentType": "application/x-protobuf"}
        },
    }


def content_id(answer):
    """Kaydedilen şemanın mesajlara yazılan kimliği; reddedildiyse None."""
    try:
        return json.loads(answer)["version"]["contentId"]
    except (json.JSONDecodeError, KeyError):
        return None


def register(content):
    path = f"{API}/groups/deneme/artifacts?ifExists=FIND_OR_CREATE_VERSION"
    result = subprocess.run(
        ["kubectl", "--context", CONTEXT, "create", "--raw", path, "-f", "-"],
        input=json.dumps(request(content)),
        capture_output=True,
        text=True,
    )
    return result.stdout or result.stderr


def read(id):
    return kubectl("get", "--raw", f"{API}/ids/contentIds/{id}", check=False)


def running():
    pods = get("pods", "-l", PODS)["items"]
    ready = [
        p
        for p in pods
        if not p["metadata"].get("deletionTimestamp")
        and any(c["ready"] for c in p["status"].get("containerStatuses", []))
    ]
    return {p["metadata"]["name"]: p["spec"]["nodeName"] for p in ready}


def main():
    problems = []

    def expect(what, ok):
        print(f"  {'tamam' if ok else 'HATA'}: {what}", flush=True)
        if not ok:
            problems.append(what)

    pods = running()
    if len(pods) != 2:
        sys.exit(f"iki registry pod'u beklendi, çalışan: {len(pods)}")
    expect("kopyalar ayrı düğümlerde", len(set(pods.values())) == 2)

    first, second = content_id(register(FIRST)), content_id(register(WITH_NEW_FIELD))
    expect("alan eklenmiş şema kabul edildi", first and second and first != second)
    answer = register(WITH_CHANGED_TYPE)
    expect("uyumsuz şema reddedildi", content_id(answer) is None and "ncompatible" in answer)

    victim = next(iter(pods))
    kubectl("delete", "pod", victim, "--grace-period=1", "--wait=false")
    # Ölen pod'a gitmiş bağlantı düşebilir; öteki kopya hemen cevap vermelidir.
    wait("öteki kopyanın cevabı", lambda: read(first) == FIRST, 30)
    wait("iki kopya", lambda: len(running()) == 2 and victim not in running(), 180)

    delete_primary()
    wait("failover'dan sonra şema", lambda: read(second) == WITH_NEW_FIELD, 120)
    expect("kimlikler değişmedi", content_id(register(FIRST)) == first)
    wait("bütün parçaların hazır olması", lambda: not unready(), 300)

    print("KIRMIZI" if problems else "YEŞİL")
    sys.exit(bool(problems))


if __name__ == "__main__":
    main()

"""Değişen dosyalardan testi çalışacak ve imajı derlenecek servisleri bulur (SPEC 20.2).

Kullanım: git diff --name-only --no-renames -z A B | python3 affected_services.py
          python3 affected_services.py --all
Çıktı GITHUB_OUTPUT biçimindedir; değerler iş akışının kullanacağı JSON listeleridir.
"""

import json
import sys

SERVICES = ["account", "fast-gateway", "fraud", "notification", "stock", "transfer"]

# Hiçbir servis bunlara bakmaz. Hiçbir listede olmayan dosya bütün servisleri çalıştırır:
# unutulan bir klasör fazla test demektir, eksik test değil.
UNRELATED = {
    "e2e-tests",
    "mobile-client",
    "debezium",
    "tasks",
    "kafka-ui",
    "redocly.yaml",
    ".gitignore",
}
ONLY_IMAGES = {"Dockerfile", ".dockerignore", "compose.yaml"}


def to_test(files):
    return _affected(files, UNRELATED | ONLY_IMAGES)


def to_build(files):
    return _affected(files, UNRELATED)


def _affected(files, ignored):
    affected = set()
    for file in files:
        top = file.split("/")[0]
        if file.endswith(".md") or top in ignored:
            continue
        if top not in SERVICES:
            return SERVICES
        affected.add(top)
    return sorted(affected)


if __name__ == "__main__":
    if sys.argv[1:] == ["--all"]:
        tests = images = SERVICES
    else:
        names = sys.stdin.buffer.read().decode(errors="surrogateescape").split("\0")
        changed = [name for name in names if name]
        tests, images = to_test(changed), to_build(changed)
    print(f"services={json.dumps(tests)}")
    print(f"images={json.dumps(images)}")

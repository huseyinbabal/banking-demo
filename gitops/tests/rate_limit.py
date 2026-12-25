"""API gateway'in POST ve GET'i ayrı sınırladığını gösterir (SPEC 22.3.14).

Kullanım: python3 gitops/tests/rate_limit.py

Gövdesi boş POST'lar ve olmayan bir kimliğe GET'ler gönderir; havale oluşmaz.
"""

import sys
from collections import Counter

from resilience import kubectl

GATEWAY = "http://apisix-gateway.apisix"
POST_LIMIT = 60
REQUESTS = 150


def problems(posts, gets, health):
    """Cevap kodlarının sayılarında beklenmeyenler."""
    found = []
    # İstekler iki pencereye bölünürse sınırın iki katı geçebilir.
    if not POST_LIMIT <= posts["400"] <= 2 * POST_LIMIT or posts["400"] + posts["429"] != REQUESTS:
        found.append(f"POST: {POST_LIMIT} istek geçmeli, kalanı 429 olmalıydı: {dict(posts)}")
    if gets != {"404": REQUESTS}:
        found.append(f"GET: POST'un sınırından etkilenmemeliydi: {dict(gets)}")
    if health != {"404": 1}:
        found.append(f"/actuator dışarıya kapalı olmalıydı: {dict(health)}")
    return found


def codes(path, count, *options):
    """Tek bağlantıdan arka arkaya sorar; böylece istekler aynı gateway kopyasına gider."""
    # Servisler gibi mesh'in içinden, curl'ü olan bir pod'dan.
    output = kubectl(
        *("exec", "kafka-node-0", "-c", "kafka", "--"),
        *("curl", "-s", "--max-time", "5", "-o", "/dev/null", "-w", "%{http_code}\\n"),
        *(*options, f"{GATEWAY}{path}?n=[1-{count}]"),
        check=False,
    )
    return Counter(output.split())


def main():
    json_body = ("-H", "Content-Type: application/json", "-d", "{}")
    posts = codes("/transfers", REQUESTS, *json_body)
    gets = codes("/transfers/00000000-0000-0000-0000-000000000000", REQUESTS)
    health = codes("/actuator/health", 1)
    print(f"POST {dict(posts)}\nGET {dict(gets)}\n/actuator/health {dict(health)}")
    found = problems(posts, gets, health)
    for problem in found:
        print(f"HATA: {problem}")
    print("KIRMIZI" if found else "YEŞİL")
    sys.exit(bool(found))


if __name__ == "__main__":
    main()

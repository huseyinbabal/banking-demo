"""Kafka'nın kimlik sorduğunu ve her kullanıcının yalnızca kendi işini yapabildiğini gösterir (SPEC 22.3.5).

Kullanım: python3 gitops/tests/kafka_access.py

transfer.events'e bir bozuk mesaj yazar; mesaj notification'ın DLT'sinde kalır.
"""

import base64
import json
import subprocess
import sys

from resilience import CONTEXT, NAMESPACE, get, wait

SERVER = "kafka-kafka-bootstrap"
DLT = "transfer.events.notification.dlt"
TOPICS = {
    "notification": {
        "transfer.events",
        "stock-order.events",
        DLT,
        "stock-order.events.notification.dlt",
    },
    "debezium": {
        "transfer.events",
        "stock-order.events",
        "transfer-db.heartbeat",
        "debezium-configs",
        "debezium-offsets",
        "debezium-status",
    },
}

# Parolalar komut satırında görünmesin diye betik de ayarlar da pod'a stdin'den gider.
SCRIPT = """
set -u
dir=$(mktemp -d); trap 'rm -rf "$dir"' EXIT; umask 077
export KAFKA_HEAP_OPTS=-Xmx96m
config() {{
  printf '%s\\n' security.protocol=SASL_PLAINTEXT sasl.mechanism=SCRAM-SHA-512 \\
    request.timeout.ms=5000 default.api.timeout.ms=10000 \\
    "sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\\"$1\\" password=\\"$2\\";" > "$dir/$3"
}}
printf '%s\\n' request.timeout.ms=5000 default.api.timeout.ms=10000 > "$dir/anonymous"
{configs}
{command}
"""


def refusals(outputs):
    """Reddedilmesi gerekirken başka bir şey olan denemeler."""
    expected = {
        "kimliksiz bağlantı": ("TimeoutException", "DisconnectException"),
        "yanlış parola": ("SaslAuthenticationException",),
        "notification olay yazdı": ("TopicAuthorizationException",),
        "debezium bildirim grubuyla okudu": ("GroupAuthorizationException",),
    }
    return [
        f"{name}: ret beklendi, cevap: {outputs[name].strip()[-200:] or 'hatasız'}"
        for name, errors in expected.items()
        if not any(error in outputs[name] for error in errors)
    ]


def visible(output):
    """kafka-topics.sh yalnızca kullanıcının görebildiği topic'leri yazar."""
    return {line.strip() for line in output.splitlines() if line.strip()}


def password(user):
    secret = get("secret", f"kafka-user-{user}")
    return base64.b64decode(secret["data"]["password"]).decode()


def client(configs):
    lines = "\n".join(f"config '{user}' '{secret}' '{name}'" for name, (user, secret) in configs.items())  # fmt: skip

    def run(command):
        result = subprocess.run(
            ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, "exec", "-i"]
            + ["kafka-node-0", "-c", "kafka", "--", "bash", "-s"],
            input=SCRIPT.format(configs=lines, command=command),
            capture_output=True,
            text=True,
            timeout=90,
        )
        return result.stdout + result.stderr

    return run


def tool(name, config, arguments):
    flag = "--consumer.config" if "consumer.sh" in name else "--command-config"
    return f'bin/{name} --bootstrap-server {SERVER}:9094 {flag} "$dir/{config}" {arguments}'


def produce(user, event_type):
    return (
        f"printf 'eventType:{event_type}\\tkafka-access\\tbozuk\\n' | bin/kafka-console-producer.sh"
        f' --bootstrap-server {SERVER}:9094 --producer.config "$dir/{user}" --topic transfer.events'
        " --property parse.key=true --property parse.headers=true"
    )


def main():
    listeners = [x["name"] for x in get("kafka", "kafka")["spec"]["kafka"]["listeners"]]
    if listeners != ["scram"]:
        sys.exit(f"Kafka yalnızca kimlikli dinleyici sunmalı, sunduğu: {', '.join(listeners)}")

    users = {user: (user, password(user)) for user in TOPICS}
    run = client(users | {"wrong": ("notification", "yanlis-parola")})

    problems = refusals(
        {
            "kimliksiz bağlantı": run(tool("kafka-topics.sh", "anonymous", "--list")),
            "yanlış parola": run(tool("kafka-topics.sh", "wrong", "--list")),
            # Reddedilmezse de zararı olmaz: notification tanımadığı türü atlar.
            "notification olay yazdı": run(produce("notification", "AccessCheck")),
            "debezium bildirim grubuyla okudu": run(
                tool(
                    "kafka-console-consumer.sh",
                    "debezium",
                    "--topic transfer.events --group notification --max-messages 1 --timeout-ms 8000",
                )
            ),
        }
    )
    for user, expected in TOPICS.items():
        seen = visible(run(tool("kafka-topics.sh", user, "--list")))
        if seen != expected:
            problems.append(f"{user} şu topic'lerde farklı: {', '.join(sorted(seen ^ expected))}")

    def dead_letters():
        output = run(tool("kafka-get-offsets.sh", "notification", f"--topic {DLT}"))
        return int(output.strip().rsplit(":", 1)[-1])

    before = dead_letters()
    run(produce("debezium", "TransferFinished"))
    wait("bozuk mesaj DLT'ye düştü", lambda: dead_letters() == before + 1, 60)

    print(json.dumps({"sorunlar": problems}, ensure_ascii=False) if problems else "YEŞİL")
    sys.exit(bool(problems))


if __name__ == "__main__":
    main()

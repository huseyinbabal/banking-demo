import unittest

from kafka_access import refusals, visible


def outputs(**changes):
    return {
        "kimliksiz bağlantı": "org.apache.kafka.common.errors.TimeoutException: ...",
        "yanlış parola": "org.apache.kafka.common.errors.SaslAuthenticationException: ...",
        "notification olay yazdı": "org.apache.kafka.common.errors.TopicAuthorizationException",
        "debezium bildirim grubuyla okudu": "...errors.GroupAuthorizationException: ...",
    } | changes


class RefusalsTest(unittest.TestCase):
    def test_every_refusal_is_expected(self):
        self.assertEqual(refusals(outputs()), [])

    def test_accepted_attempt_is_a_problem(self):
        found = refusals(outputs(**{"notification olay yazdı": ""}))

        self.assertEqual(len(found), 1)
        self.assertIn("notification olay yazdı", found[0])

    def test_unreachable_broker_is_not_taken_for_a_wrong_password(self):
        found = refusals(outputs(**{"yanlış parola": "TimeoutException"}))

        self.assertEqual(len(found), 1)


class VisibleTest(unittest.TestCase):
    def test_topics_are_read_line_by_line(self):
        self.assertEqual(visible("a.events\n\nb.events\n"), {"a.events", "b.events"})


if __name__ == "__main__":
    unittest.main()

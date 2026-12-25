import unittest

from alerts import sent


class SentTest(unittest.TestCase):
    def test_only_slack_is_counted(self):
        metrics = "\n".join(
            [
                "# TYPE alertmanager_notifications_total counter",
                'alertmanager_notifications_total{integration="email",receiver_name="x"} 9',
                'alertmanager_notifications_total{integration="slack",receiver_name="slack"} 3',
                'alertmanager_notifications_failed_total{integration="slack",reason="clientError"} 1',
                'alertmanager_notifications_failed_total{integration="slack",reason="other"} 1',
            ]
        )
        self.assertEqual(sent(metrics), (3, 2))


if __name__ == "__main__":
    unittest.main()

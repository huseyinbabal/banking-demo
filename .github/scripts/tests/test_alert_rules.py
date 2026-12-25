import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1]))

from alert_rules import incomplete  # noqa: E402


class IncompleteTest(unittest.TestCase):
    RULE = {
        "alert": "ServiceDown",
        "labels": {"channel": "slack"},
        "annotations": {"summary": "kapalı", "description": "loguna bak"},
    }

    def test_complete_rule_is_accepted(self):
        self.assertEqual(incomplete([self.RULE]), [])

    def test_rule_that_would_not_reach_slack_is_reported(self):
        self.assertEqual(incomplete([{**self.RULE, "labels": {}}]), ["ServiceDown"])

    def test_rule_without_a_description_is_reported(self):
        rule = {**self.RULE, "annotations": {"summary": "kapalı"}}
        self.assertEqual(incomplete([rule]), ["ServiceDown"])


if __name__ == "__main__":
    unittest.main()

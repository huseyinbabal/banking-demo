import json
import unittest

from schema_registry import content_id


class ContentIdTest(unittest.TestCase):
    def test_id_of_the_registered_schema(self):
        answer = json.dumps({"artifact": {}, "version": {"version": "1", "contentId": 7}})

        self.assertEqual(content_id(answer), 7)

    def test_rejected_schema_has_no_id(self):
        self.assertIsNone(content_id('{"title": "RuleViolationException", "status": 409}'))

    def test_unreachable_registry_has_no_id(self):
        self.assertIsNone(content_id("Error from server (ServiceUnavailable)"))


if __name__ == "__main__":
    unittest.main()

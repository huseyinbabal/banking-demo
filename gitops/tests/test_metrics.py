import unittest

from metrics import CHECKS, missing


class MetricsTest(unittest.TestCase):
    def test_nothing_is_missing(self):
        self.assertEqual(missing({name: expected for name, (_, expected) in CHECKS.items()}), [])

    def test_missing_node_is_reported(self):
        counts = {name: expected for name, (_, expected) in CHECKS.items()}
        first = next(iter(CHECKS))
        counts[first] -= 1
        self.assertEqual(missing(counts), [f"{first}: 2, beklenen 3"])


if __name__ == "__main__":
    unittest.main()

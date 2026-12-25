import unittest

from rate_limit import problems

POSTS = {"400": 60, "429": 90}
GETS = {"404": 150}
HEALTH = {"404": 1}


class ProblemsTest(unittest.TestCase):
    def test_separate_limits_are_fine(self):
        self.assertEqual(problems(POSTS, GETS, HEALTH), [])

    def test_requests_split_over_two_windows_are_fine(self):
        self.assertEqual(problems({"400": 120, "429": 30}, GETS, HEALTH), [])

    def test_unlimited_post_is_a_problem(self):
        self.assertEqual(len(problems({"400": 150, "429": 0}, GETS, HEALTH)), 1)

    def test_get_sharing_the_post_limit_is_a_problem(self):
        self.assertEqual(len(problems(POSTS, {"404": 10, "429": 140}, HEALTH)), 1)

    def test_open_actuator_is_a_problem(self):
        self.assertEqual(len(problems(POSTS, GETS, {"200": 1})), 1)


if __name__ == "__main__":
    unittest.main()

import unittest

from backend.main import _ioc_retry_wait_seconds


class IOCZeroFillRetryTimingTests(unittest.TestCase):
    def test_second_attempt_is_due_five_seconds_after_first(self):
        self.assertEqual(_ioc_retry_wait_seconds(2, 100.0, 100.0), 5.0)
        self.assertEqual(_ioc_retry_wait_seconds(2, 100.0, 102.0), 3.0)
        self.assertEqual(_ioc_retry_wait_seconds(2, 100.0, 105.0), 0.0)

    def test_third_attempt_is_due_ten_seconds_after_first(self):
        self.assertEqual(_ioc_retry_wait_seconds(3, 100.0, 100.0), 10.0)
        self.assertEqual(_ioc_retry_wait_seconds(3, 100.0, 107.0), 3.0)
        self.assertEqual(_ioc_retry_wait_seconds(3, 100.0, 110.0), 0.0)
        self.assertEqual(_ioc_retry_wait_seconds(3, 100.0, 112.0), 0.0)


if __name__ == "__main__":
    unittest.main()

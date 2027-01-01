# SPDX-License-Identifier: Apache-2.0
import unittest

from check_hive_coverage import check_coverage


def suite(*cases):
    return [{"name": "engine", "testCases": {str(i): case for i, case in enumerate(cases)}}]


def case(name, **result):
    return {"name": name, "summaryResult": {"pass": True, **result}}


class CoverageTest(unittest.TestCase):
    def test_success(self):
        self.assertEqual(check_coverage(suite(case("frame"), case("blob")), 2,
                                        [r"engine/frame$", r"/blob$"]), 2)

    def test_empty_results(self):
        for suites in ([], suite()):
            with self.subTest(suites=suites), self.assertRaises(ValueError):
                check_coverage(suites, 1, [])

    def test_missing_required_suite_is_not_hidden_by_other_passes(self):
        with self.assertRaisesRegex(ValueError, "required test pattern"):
            check_coverage(suite(case("blob")), 1, ["frame"])

    def test_failure_even_when_minimum_is_met(self):
        with self.assertRaisesRegex(ValueError, "failed or unfinished"):
            check_coverage(suite(case("ok"), case("bad", **{"pass": False})), 1, [])

    def test_unfinished(self):
        with self.assertRaisesRegex(ValueError, "failed or unfinished"):
            check_coverage(suite({"name": "unfinished"}), 1, [])

    def test_skips_do_not_satisfy_coverage(self):
        for skipped in (case("frame", skipped=True), case("frame", details="Skipped: unsupported"),
                        {**case("frame"), "skipped": True}):
            with self.subTest(skipped=skipped), self.assertRaises(ValueError):
                check_coverage(suite(case("other"), skipped), 1, ["/frame$"])

    def test_minimum_cannot_disable_gate(self):
        with self.assertRaises(ValueError):
            check_coverage([], 0, [])

    def test_literal_false_string_is_not_a_pass(self):
        with self.assertRaises(ValueError):
            check_coverage(suite(case("frame", **{"pass": "false"})), 1, [])


if __name__ == "__main__":
    unittest.main()

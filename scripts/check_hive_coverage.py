# SPDX-License-Identifier: Apache-2.0
"""Fail a Hive run that did not execute the required test coverage."""

import argparse
import json
import os
import re
from pathlib import Path


def check_coverage(suites, minimum, patterns):
    if minimum < 1:
        raise ValueError("minimum must be at least one")
    executed = []
    failures = []
    for suite in suites:
        cases = suite.get("testCases", {})
        if not isinstance(cases, dict):
            raise ValueError("invalid testCases object")
        for case in cases.values():
            name = f"{suite.get('name', '')}/{case.get('name', '')}"
            result = case.get("summaryResult", {})
            skipped = (case.get("skipped") is True or result.get("skipped") is True
                       or re.match(r"(?i)^\s*skip(?:ped)?\b", result.get("details", "")))
            if result.get("pass") is not True:
                failures.append(name)
            elif not skipped:
                executed.append(name)
    errors = []
    if failures:
        errors.append(f"{len(failures)} failed or unfinished tests")
    if len(executed) < minimum:
        errors.append(f"only {len(executed)} tests executed successfully; minimum is {minimum}")
    for pattern in patterns:
        if not any(re.search(pattern, name) for name in executed):
            errors.append(f"required test pattern did not execute successfully: {pattern}")
    if errors:
        raise ValueError("; ".join(errors))
    return len(executed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--minimum", type=int, default=1)
    args = parser.parse_args()
    suites = [json.loads(path.read_text()) for path in sorted(args.results.glob("[0-9]*.json"))]
    patterns = [line.strip() for line in os.environ.get("EXPECTED_TESTS", "").splitlines()
                if line.strip()]
    count = check_coverage(suites, args.minimum, patterns)
    print(f"Coverage verified: {count} tests executed successfully")


if __name__ == "__main__":
    main()

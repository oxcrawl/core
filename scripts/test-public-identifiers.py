#!/usr/bin/env python3
"""Fixture checks for the published-identifier scanner."""

import importlib.util
import pathlib
import unittest

spec = importlib.util.spec_from_file_location(
    "public_identifiers", pathlib.Path(__file__).with_name("check-public-identifiers.py")
)
scanner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(scanner)


class IdentifierScanTests(unittest.TestCase):
    def test_accepts_documented_fixtures(self):
        text = "\n".join([
            "arn:aws:iam::123456789012:role/example",
            "arn:aws:iam::012345678901:role/example",
            "arn:aws:iam::999999999999:role/example",
            "i-0123456789abcdef0",
            "vpc-0123456789abcdef1",
            "numerator 415800000000",
        ])
        self.assertEqual(scanner.violations(text), [])

    def test_rejects_other_accounts_and_resource_ids(self):
        account = "1111" + "2222" + "3333"
        instance = "i-" + "abcde" + "f0123456789a"
        line = f"arn:aws:iam::{account}:role/example {instance}"
        found = scanner.violations(line)
        self.assertEqual(len(found), 2)
        self.assertIn(account, found[0])
        self.assertIn(instance, found[1])


if __name__ == "__main__":
    unittest.main()

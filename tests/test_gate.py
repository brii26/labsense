import unittest

from src.quality.gate import RULES, run_rules
from src.quality.sample import sample_batch


class GateRulesTest(unittest.TestCase):
    def test_there_are_eight_rules_numbered_1_to_8_with_a_decision_each(self):
        self.assertEqual([r.number for r in RULES], list(range(1, 9)))
        self.assertTrue(all(r.decision in {"quarantine", "drop", "pass"} for r in RULES))

    def test_each_rule_finds_exactly_its_one_known_bad_row(self):
        table = run_rules(sample_batch(), range(1, 9))
        self.assertEqual(list(table["failed_rows"]), [1] * 8)
        self.assertEqual(set(table["result"]), {"FAIL"})

    def test_a_clean_batch_passes_every_rule(self):
        clean = sample_batch().iloc[:12]
        self.assertEqual(set(run_rules(clean, range(1, 9))["result"]), {"PASS"})


if __name__ == "__main__":
    unittest.main()

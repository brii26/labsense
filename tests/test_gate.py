import unittest

from src.quality.gate import (
    EXPECTED_CELLS,
    PRESENT_CELLS,
    RULES,
    TOTAL_ROWS,
    VALID_ROWS,
    export_slis,
    route,
    run_rules,
)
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


class SliTest(unittest.TestCase):
    def test_values_equal_the_hand_count(self):
        # hand count: 13 of 20 rows pass; 5 sensors over 14 windows = 70 cells, 13 hold data
        validity, completeness = export_slis(route(sample_batch()))
        self.assertAlmostEqual(validity, 13 / 20)
        self.assertAlmostEqual(completeness, 13 / 70)
        self.assertEqual(VALID_ROWS._value.get(), 13)
        self.assertEqual(TOTAL_ROWS._value.get(), 20)
        self.assertEqual(PRESENT_CELLS._value.get(), 13)
        self.assertEqual(EXPECTED_CELLS._value.get(), 70)


class RouteTest(unittest.TestCase):
    def test_known_bad_rows_go_where_the_rules_say(self):
        routed = route(sample_batch())
        counts = {k: len(v) for k, v in routed.items()}
        self.assertEqual(counts, {"pass": 13, "quarantine": 6, "drop": 1})
        self.assertEqual(list(routed["quarantine"]["rule"]), [1, 2, 3, 4, 5, 6])
        self.assertEqual(len(routed["pass"]) + len(routed["quarantine"]) + len(routed["drop"]), 20)

    def test_first_failed_quarantine_rule_wins(self):
        df = sample_batch().iloc[:1].copy()
        df["temperature"], df["humidity"] = 200.0, -1.0
        self.assertEqual(list(route(df)["quarantine"]["rule"]), [3])


if __name__ == "__main__":
    unittest.main()

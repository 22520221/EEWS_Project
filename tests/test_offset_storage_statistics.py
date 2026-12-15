import unittest

from experiments import validate_offset_storage as validator

from experiments.offset_storage_statistics import (
    MessageStatistics,
    update_event_statistics,
    update_run_statistics,
    update_validation_statistics
)

TARGET_RUN_ID = "A7F29C10"
OTHER_RUN_ID = "B8E39D20"

EVENT_1 = TARGET_RUN_ID + "-000001"
EVENT_2 = TARGET_RUN_ID + "-000002"


def make_result(
    event_id=EVENT_1,
    run_id=TARGET_RUN_ID,
    sequence=1,
    scope=validator.SCOPE_IN,
    classification=validator.CLASS_VALID,
    source_file="worker01.jsonl",
    line_number=1,
    errors=(),
    warnings=()
):
    return validator.RecordValidationResult(
        source_file=source_file,
        line_number=line_number,
        event_id=event_id,
        run_id=run_id,
        sequence=sequence,
        scope=scope,
        classification=classification,
        errors=errors,
        warnings=warnings
    )


class TestEventStatistics(unittest.TestCase):

    def setUp(self):
        self.stats = MessageStatistics(TARGET_RUN_ID)

    def update(self, **kwargs):
        result = make_result(**kwargs)
        update_event_statistics(self.stats, result)

    def test_empty_statistics(self):
        self.assertEqual(self.stats.unique_event_ids, 0)
        self.assertEqual(self.stats.records_with_event_id, 0)
        self.assertEqual(self.stats.records_without_event_id, 0)

    def test_single_valid_event(self):
        self.update()

        self.assertEqual(
            self.stats.event_id_counts,
            {EVENT_1: 1}
        )
        self.assertEqual(
            self.stats.valid_event_id_counts,
            {EVENT_1: 1}
        )
        self.assertFalse(self.stats.invalid_event_id_counts)

    def test_multiple_unique_events(self):
        self.update()
        self.update(event_id=EVENT_2, sequence=2)

        self.assertEqual(self.stats.unique_event_ids, 2)
        self.assertEqual(self.stats.records_with_event_id, 2)

    def test_duplicate_event(self):
        for _ in range(3):
            self.update()

        self.assertEqual(self.stats.unique_event_ids, 1)
        self.assertEqual(self.stats.records_with_event_id, 3)
        self.assertEqual(self.stats.event_id_counts[EVENT_1], 3)

    def test_duplicate_across_files(self):
        self.update(source_file="worker01.jsonl")
        self.update(source_file="worker02.jsonl")

        self.assertEqual(self.stats.unique_event_ids, 1)
        self.assertEqual(self.stats.event_id_counts[EVENT_1], 2)

    def test_invalid_event_with_id(self):
        self.update(
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.event_id_counts,
            {EVENT_1: 1}
        )
        self.assertEqual(
            self.stats.invalid_event_id_counts,
            {EVENT_1: 1}
        )
        self.assertFalse(self.stats.valid_event_id_counts)

    def test_mixed_valid_invalid_event(self):
        self.update()
        self.update(
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(self.stats.event_id_counts[EVENT_1], 2)
        self.assertEqual(self.stats.valid_event_id_counts[EVENT_1], 1)
        self.assertEqual(self.stats.invalid_event_id_counts[EVENT_1], 1)

    def test_missing_event_id(self):
        self.update(
            event_id=None,
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(self.stats.records_without_event_id, 1)
        self.assertFalse(self.stats.event_id_counts)

    def test_empty_event_ids(self):
        for event_id in ("", " ", "\t"):
            with self.subTest(event_id=event_id):
                self.update(
                    event_id=event_id,
                    classification=validator.CLASS_INVALID
                )

        self.assertEqual(self.stats.records_without_event_id, 3)
        self.assertFalse(self.stats.event_id_counts)

    def test_other_run_excluded(self):
        self.update(
            event_id=OTHER_RUN_ID + "-000001",
            run_id=OTHER_RUN_ID,
            scope=validator.SCOPE_OTHER,
            classification=validator.CLASS_EXCLUDED
        )

        self.assertFalse(self.stats.event_id_counts)
        self.assertEqual(self.stats.records_without_event_id, 0)

    def test_unresolved_record_without_id(self):
        self.update(
            event_id=None,
            run_id=None,
            sequence=None,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID
        )

        self.assertFalse(self.stats.event_id_counts)
        self.assertEqual(self.stats.records_without_event_id, 0)

    def test_unresolved_record_with_id(self):
        self.update(
            event_id="UNKNOWN-000001",
            run_id=None,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID
        )

        self.assertFalse(self.stats.event_id_counts)

    def test_malformed_readable_event_id(self):
        self.update(
            event_id=TARGET_RUN_ID + "-INVALID",
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.invalid_event_id_counts,
            {TARGET_RUN_ID + "-INVALID": 1}
        )

    def test_preserve_original_event_id(self):
        event_id = " " + EVENT_1 + " "

        self.update(
            event_id=event_id,
            classification=validator.CLASS_INVALID
        )

        self.assertIn(event_id, self.stats.event_id_counts)
        self.assertNotIn(EVENT_1, self.stats.event_id_counts)

    def test_file_error_rejected(self):
        result = validator.FileValidationResult(
            source_file="worker01.jsonl",
            errors=(
                validator.ValidationIssue(
                    "F03",
                    "Read failure"
                ),
            )
        )

        with self.assertRaises(TypeError):
            update_event_statistics(self.stats, result)

        self.assertFalse(self.stats.event_id_counts)

    def test_invalid_classification_rejected(self):
        with self.assertRaises(ValueError):
            self.update(
                classification="UNKNOWN"
            )

        self.assertFalse(self.stats.event_id_counts)

    def test_statistics_isolation(self):
        another = MessageStatistics(TARGET_RUN_ID)

        self.update()

        self.assertFalse(another.event_id_counts)
        self.assertFalse(another.valid_event_id_counts)

    def test_event_count_consistency(self):
        self.update()
        self.update()
        self.update(
            classification=validator.CLASS_INVALID
        )
        self.update(event_id=EVENT_2, sequence=2)
        self.update(
            event_id=None,
            classification=validator.CLASS_INVALID
        )

        for event_id, count in self.stats.event_id_counts.items():
            self.assertEqual(
                count,
                self.stats.valid_event_id_counts[event_id]
                + self.stats.invalid_event_id_counts[event_id]
            )

        self.assertEqual(self.stats.unique_event_ids, 2)
        self.assertEqual(self.stats.records_with_event_id, 4)
        self.assertEqual(self.stats.records_without_event_id, 1)


class TestRunStatistics(unittest.TestCase):

    def setUp(self):
        self.stats = MessageStatistics(TARGET_RUN_ID)

    def update(self, **kwargs):
        result = make_result(**kwargs)
        update_run_statistics(self.stats, result)

    def test_empty_run_statistics(self):
        self.assertEqual(
            self.stats.target_run_id,
            TARGET_RUN_ID
        )
        self.assertEqual(self.stats.unique_run_ids, 0)
        self.assertEqual(self.stats.records_without_run_id, 0)
        self.assertFalse(self.stats.run_id_counts)
        self.assertFalse(self.stats.excluded_run_id_counts)

    def test_single_target_run(self):
        self.update()

        self.assertEqual(
            self.stats.run_id_counts,
            {TARGET_RUN_ID: 1}
        )
        self.assertEqual(self.stats.unique_run_ids, 1)

    def test_repeated_target_run(self):
        for _ in range(5):
            self.update()

        self.assertEqual(
            self.stats.run_id_counts[TARGET_RUN_ID],
            5
        )
        self.assertEqual(self.stats.unique_run_ids, 1)

    def test_invalid_target_record(self):
        self.update(
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.run_id_counts,
            {TARGET_RUN_ID: 1}
        )

    def test_other_run(self):
        self.update(
            event_id=OTHER_RUN_ID + "-000001",
            run_id=OTHER_RUN_ID,
            scope=validator.SCOPE_OTHER,
            classification=validator.CLASS_EXCLUDED
        )

        self.assertEqual(
            self.stats.run_id_counts,
            {OTHER_RUN_ID: 1}
        )

        self.assertEqual(
            self.stats.excluded_run_id_counts,
            {OTHER_RUN_ID: 1}
        )

    def test_multiple_runs(self):
        self.update()

        for run_id in (OTHER_RUN_ID, "C9F40E31"):
            self.update(
                event_id=run_id + "-000001",
                run_id=run_id,
                scope=validator.SCOPE_OTHER,
                classification=validator.CLASS_EXCLUDED
            )

        self.assertEqual(self.stats.unique_run_ids, 3)

        self.assertEqual(
            self.stats.run_id_counts,
            {
                TARGET_RUN_ID: 1,
                OTHER_RUN_ID: 1,
                "C9F40E31": 1
            }
        )

    def test_repeated_excluded_run(self):
        for _ in range(3):
            self.update(
                event_id=OTHER_RUN_ID + "-000001",
                run_id=OTHER_RUN_ID,
                scope=validator.SCOPE_OTHER,
                classification=validator.CLASS_EXCLUDED
            )

        self.assertEqual(
            self.stats.run_id_counts[OTHER_RUN_ID],
            3
        )

        self.assertEqual(
            self.stats.excluded_run_id_counts[OTHER_RUN_ID],
            3
        )

    def test_missing_run_id_in_scope(self):
        self.update(
            run_id=None,
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.records_without_run_id,
            1
        )
        self.assertFalse(self.stats.run_id_counts)

    def test_unresolved_without_run_id(self):
        self.update(
            event_id=None,
            run_id=None,
            sequence=None,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.records_without_run_id,
            1
        )
        self.assertFalse(self.stats.run_id_counts)

    def test_unresolved_with_readable_run_id(self):
        self.update(
            event_id=None,
            run_id=OTHER_RUN_ID,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.run_id_counts,
            {OTHER_RUN_ID: 1}
        )

        self.assertFalse(
            self.stats.excluded_run_id_counts
        )

    def test_empty_run_ids(self):
        for run_id in ("", " ", "\t", None):
            with self.subTest(run_id=run_id):
                self.update(
                    run_id=run_id,
                    classification=validator.CLASS_INVALID
                )

        self.assertEqual(
            self.stats.records_without_run_id,
            4
        )

        self.assertFalse(self.stats.run_id_counts)

    def test_preserve_malformed_run_id(self):
        self.update(
            run_id="INVALID-RUN",
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.run_id_counts,
            {"INVALID-RUN": 1}
        )

    def test_preserve_original_run_id(self):
        run_id = " " + TARGET_RUN_ID + " "

        self.update(
            run_id=run_id,
            classification=validator.CLASS_INVALID
        )

        self.assertIn(
            run_id,
            self.stats.run_id_counts
        )

        self.assertNotIn(
            TARGET_RUN_ID,
            self.stats.run_id_counts
        )

    def test_file_error_rejected(self):
        result = validator.FileValidationResult(
            source_file="worker01.jsonl",
            errors=(
                validator.ValidationIssue(
                    "F03",
                    "Read failure"
                ),
            )
        )

        with self.assertRaises(TypeError):
            update_run_statistics(
                self.stats,
                result
            )

        self.assertFalse(self.stats.run_id_counts)

    def test_unknown_scope_rejected(self):
        with self.assertRaises(ValueError):
            self.update(scope="UNKNOWN")

        self.assertFalse(self.stats.run_id_counts)

    def test_invalid_classification_rejected(self):
        cases = [
            (validator.SCOPE_IN, validator.CLASS_EXCLUDED),
            (validator.SCOPE_OTHER, validator.CLASS_VALID),
            (validator.SCOPE_UNRESOLVED, validator.CLASS_VALID),
        ]

        for scope, classification in cases:
            with self.subTest(
                scope=scope,
                classification=classification
            ):
                with self.assertRaises(ValueError):
                    self.update(
                        scope=scope,
                        classification=classification
                    )

        self.assertFalse(self.stats.run_id_counts)

    def test_excluded_without_run_id_rejected(self):
        with self.assertRaises(ValueError):
            self.update(
                run_id=None,
                scope=validator.SCOPE_OTHER,
                classification=validator.CLASS_EXCLUDED
            )

        self.assertFalse(self.stats.run_id_counts)

        self.assertEqual(
            self.stats.records_without_run_id,
            0
        )

    def test_target_run_exclusion_rejected(self):
        with self.assertRaises(ValueError):
            self.update(
                run_id=TARGET_RUN_ID,
                scope=validator.SCOPE_OTHER,
                classification=validator.CLASS_EXCLUDED
            )

        self.assertFalse(self.stats.run_id_counts)

    def test_statistics_isolation(self):
        another = MessageStatistics(TARGET_RUN_ID)

        self.update()

        self.assertFalse(another.run_id_counts)
        self.assertFalse(another.excluded_run_id_counts)

    def test_run_count_consistency(self):
        for _ in range(3):
            self.update()

        for _ in range(2):
            self.update(
                event_id=OTHER_RUN_ID + "-000001",
                run_id=OTHER_RUN_ID,
                scope=validator.SCOPE_OTHER,
                classification=validator.CLASS_EXCLUDED
            )

        self.update(
            run_id=None,
            classification=validator.CLASS_INVALID
        )

        self.update(
            event_id=None,
            run_id=OTHER_RUN_ID,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID
        )

        self.assertEqual(
            self.stats.run_id_counts,
            {
                TARGET_RUN_ID: 3,
                OTHER_RUN_ID: 3
            }
        )

        self.assertEqual(
            self.stats.excluded_run_id_counts,
            {OTHER_RUN_ID: 2}
        )

        self.assertEqual(self.stats.unique_run_ids, 2)

        self.assertEqual(
            self.stats.records_without_run_id,
            1
        )

        self.assertEqual(
            sum(self.stats.run_id_counts.values())
            + self.stats.records_without_run_id,
            7
        )

class TestValidationStatistics(unittest.TestCase):

    def setUp(self):
        self.statistics = MessageStatistics(
            TARGET_RUN_ID
        )

    def update(self, **kwargs):
        result = make_result(**kwargs)

        update_validation_statistics(
            self.statistics,
            result
        )

    def make_issue(self, rule_id="N01"):
        return validator.ValidationIssue(
            rule_id,
            "Test validation error"
        )

    def update_file(self, source_file, errors):
        result = validator.FileValidationResult(
            source_file=source_file,
            errors=errors
        )

        update_validation_statistics(
            self.statistics,
            result
        )

    # ======================================
    # GROUP 1: RECORD CLASSIFICATION
    # ======================================

    def test_empty_statistics(self):
        s = self.statistics

        self.assertEqual(s.total_records, 0)
        self.assertEqual(s.valid_records, 0)
        self.assertEqual(s.invalid_records, 0)
        self.assertEqual(s.excluded_records, 0)
        self.assertEqual(s.file_error_count, 0)

    def test_single_valid_record(self):
        self.update()

        s = self.statistics

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.in_scope_records, 1)
        self.assertEqual(s.valid_records, 1)
        self.assertEqual(s.invalid_records, 0)

    def test_multiple_valid_records(self):
        for _ in range(5):
            self.update()

        self.assertEqual(
            self.statistics.valid_records,
            5
        )

        self.assertEqual(
            self.statistics.total_records,
            5
        )

    def test_in_scope_invalid_record(self):
        self.update(
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue(),)
        )

        s = self.statistics

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.in_scope_records, 1)
        self.assertEqual(s.invalid_records, 1)
        self.assertEqual(s.in_scope_invalid_records, 1)
        self.assertEqual(s.valid_records, 0)

    def test_other_run_excluded(self):
        self.update(
            run_id=OTHER_RUN_ID,
            event_id=f"{OTHER_RUN_ID}-000001",
            scope=validator.SCOPE_OTHER,
            classification=validator.CLASS_EXCLUDED
        )

        s = self.statistics

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.excluded_records, 1)
        self.assertEqual(s.in_scope_records, 0)
        self.assertEqual(s.invalid_records, 0)

    def test_unresolved_invalid_record(self):
        self.update(
            run_id=None,
            event_id=None,
            sequence=None,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue("I08"),)
        )

        s = self.statistics

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.unresolved_records, 1)
        self.assertEqual(s.invalid_records, 1)
        self.assertEqual(
            s.unattributed_invalid_records,
            1
        )
        self.assertEqual(s.in_scope_records, 0)

    # ======================================
    # GROUP 2: ERROR RULE STATISTICS
    # ======================================

    def test_single_error_rule(self):
        self.update(
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue("N01"),)
        )

        self.assertEqual(
            dict(self.statistics.error_rule_counts),
            {"N01": 1}
        )

    def test_multiple_error_rules(self):
        self.update(
            classification=validator.CLASS_INVALID,
            errors=(
                self.make_issue("N01"),
                self.make_issue("N03"),
                self.make_issue("W04")
            )
        )

        self.assertEqual(
            dict(self.statistics.error_rule_counts),
            {
                "N01": 1,
                "N03": 1,
                "W04": 1
            }
        )

        self.assertEqual(
            self.statistics.invalid_records,
            1
        )

    def test_repeated_error_rule(self):
        self.update(
            classification=validator.CLASS_INVALID,
            errors=(
                self.make_issue("N01"),
                self.make_issue("N01")
            )
        )

        self.update(
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue("N01"),)
        )

        self.assertEqual(
            dict(self.statistics.error_rule_counts),
            {"N01": 3}
        )

        self.assertEqual(
            self.statistics.invalid_records,
            2
        )

    # ======================================
    # GROUP 3: WARNING STATISTICS
    # ======================================

    def test_valid_record_with_warning(self):
        self.update(
            warnings=("Unknown field",)
        )

        s = self.statistics

        self.assertEqual(s.valid_records, 1)
        self.assertEqual(s.invalid_records, 0)
        self.assertEqual(s.records_with_warnings, 1)
        self.assertEqual(s.warning_count, 1)

    def test_multiple_warnings_per_record(self):
        self.update(
            warnings=(
                "Warning A",
                "Warning B",
                "Warning C"
            )
        )

        s = self.statistics

        self.assertEqual(s.records_with_warnings, 1)
        self.assertEqual(s.warning_count, 3)

    def test_invalid_record_with_warnings(self):
        self.update(
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue(),),
            warnings=("Warning A", "Warning B")
        )

        s = self.statistics

        self.assertEqual(s.invalid_records, 1)
        self.assertEqual(s.records_with_warnings, 1)
        self.assertEqual(s.warning_count, 2)

    # ======================================
    # GROUP 4: FILE ERROR STATISTICS
    # ======================================

    def test_single_file_error(self):
        self.update_file(
            "worker01.jsonl",
            (self.make_issue("F03"),)
        )

        s = self.statistics

        self.assertEqual(s.total_records, 0)
        self.assertEqual(s.invalid_records, 0)
        self.assertEqual(s.file_error_count, 1)

        self.assertEqual(
            dict(s.file_error_counts),
            {"worker01.jsonl": 1}
        )

    def test_multiple_file_errors(self):
        for name in (
            "worker01.jsonl",
            "worker02.jsonl",
            "worker01.jsonl"
        ):
            self.update_file(
                name,
                (self.make_issue("F03"),)
            )

        s = self.statistics

        self.assertEqual(s.file_error_count, 3)

        self.assertEqual(
            dict(s.file_error_counts),
            {
                "worker01.jsonl": 2,
                "worker02.jsonl": 1
            }
        )

    def test_global_file_error(self):
        self.update_file(
            None,
            (self.make_issue("F01"),)
        )

        s = self.statistics

        self.assertEqual(s.file_error_count, 1)
        self.assertEqual(s.total_records, 0)
        self.assertEqual(dict(s.file_error_counts), {})

        self.assertEqual(
            dict(s.file_error_rule_counts),
            {"F01": 1}
        )

    def test_multiple_file_error_rules(self):
        self.update_file(
            "worker01.jsonl",
            (
                self.make_issue("F03"),
                self.make_issue("F03")
            )
        )

        s = self.statistics

        self.assertEqual(s.file_error_count, 1)

        self.assertEqual(
            dict(s.file_error_rule_counts),
            {"F03": 2}
        )

    def test_file_errors_separate_from_record_errors(self):
        self.update(
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue("N01"),)
        )

        self.update_file(
            "worker01.jsonl",
            (self.make_issue("F03"),)
        )

        s = self.statistics

        self.assertEqual(s.total_records, 1)
        self.assertEqual(s.invalid_records, 1)
        self.assertEqual(s.file_error_count, 1)

        self.assertEqual(
            dict(s.error_rule_counts),
            {"N01": 1}
        )

        self.assertEqual(
            dict(s.file_error_rule_counts),
            {"F03": 1}
        )

    # ======================================
    # GROUP 5: INVALID INPUT
    # ======================================

    def test_unsupported_result_type(self):
        before = self.statistics.to_dict()

        with self.assertRaises(TypeError):
            update_validation_statistics(
                self.statistics,
                {}
            )

        self.assertEqual(
            self.statistics.to_dict(),
            before
        )

    def test_invalid_scope(self):
        before = self.statistics.to_dict()

        with self.assertRaises(ValueError):
            self.update(scope="UNKNOWN")

        self.assertEqual(
            self.statistics.to_dict(),
            before
        )

    def test_invalid_scope_classification(self):
        before = self.statistics.to_dict()

        combinations = (
            (
                validator.SCOPE_IN,
                validator.CLASS_EXCLUDED
            ),
            (
                validator.SCOPE_OTHER,
                validator.CLASS_VALID
            ),
            (
                validator.SCOPE_UNRESOLVED,
                validator.CLASS_VALID
            )
        )

        for scope, classification in combinations:
            with self.subTest(
                scope=scope,
                classification=classification
            ):
                with self.assertRaises(ValueError):
                    self.update(
                        scope=scope,
                        classification=classification
                    )

                self.assertEqual(
                    self.statistics.to_dict(),
                    before
                )

    def test_invalid_record_diagnostics(self):
        before = self.statistics.to_dict()

        cases = (
            {
                "classification": validator.CLASS_VALID,
                "errors": (self.make_issue(),)
            },
            {
                "classification": validator.CLASS_INVALID,
                "errors": ()
            },
            {
                "scope": validator.SCOPE_OTHER,
                "classification": validator.CLASS_EXCLUDED,
                "errors": (self.make_issue(),)
            },
            {
                "scope": validator.SCOPE_OTHER,
                "classification": validator.CLASS_EXCLUDED,
                "warnings": ("Unexpected warning",)
            }
        )

        for case in cases:
            with self.subTest(case=case):
                with self.assertRaises(ValueError):
                    self.update(**case)

                self.assertEqual(
                    self.statistics.to_dict(),
                    before
                )

    def test_invalid_file_classification(self):
        before = self.statistics.to_dict()

        result = validator.FileValidationResult(
            source_file="worker01.jsonl",
            errors=(self.make_issue("F03"),),
            classification="INVALID"
        )

        with self.assertRaises(ValueError):
            update_validation_statistics(
                self.statistics,
                result
            )

        self.assertEqual(
            self.statistics.to_dict(),
            before
        )

    # ======================================
    # GROUP 6: CONSISTENCY AND ISOLATION
    # ======================================

    def test_statistics_isolation(self):
        other = MessageStatistics(TARGET_RUN_ID)

        self.update(
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue(),)
        )

        self.assertEqual(other.total_records, 0)
        self.assertEqual(other.invalid_records, 0)
        self.assertEqual(dict(other.error_rule_counts), {})

    def test_validation_count_consistency(self):
        for _ in range(3):
            self.update()

        for _ in range(2):
            self.update(
                classification=validator.CLASS_INVALID,
                errors=(self.make_issue(),)
            )

        self.update(
            run_id=OTHER_RUN_ID,
            event_id=f"{OTHER_RUN_ID}-000001",
            scope=validator.SCOPE_OTHER,
            classification=validator.CLASS_EXCLUDED
        )

        self.update(
            run_id=None,
            event_id=None,
            sequence=None,
            scope=validator.SCOPE_UNRESOLVED,
            classification=validator.CLASS_INVALID,
            errors=(self.make_issue("I08"),)
        )

        self.update_file(
            "worker01.jsonl",
            (self.make_issue("F03"),)
        )

        s = self.statistics

        self.assertEqual(s.total_records, 7)
        self.assertEqual(s.in_scope_records, 5)
        self.assertEqual(s.valid_records, 3)
        self.assertEqual(s.invalid_records, 3)
        self.assertEqual(s.excluded_records, 1)
        self.assertEqual(s.unresolved_records, 1)
        self.assertEqual(s.file_error_count, 1)

        self.assertEqual(
            s.total_records,
            s.in_scope_records
            + s.excluded_records
            + s.unresolved_records
        )

        self.assertEqual(
            s.total_records,
            s.valid_records
            + s.invalid_records
            + s.excluded_records
        )

        self.assertEqual(
            s.in_scope_records,
            s.valid_records
            + s.in_scope_invalid_records
        )

        self.assertEqual(
            s.invalid_records,
            s.in_scope_invalid_records
            + s.unattributed_invalid_records
        )

        self.assertEqual(
            s.unresolved_records,
            s.unattributed_invalid_records
        )

if __name__ == "__main__":
    unittest.main(verbosity=2)
import sys
import io
import json
import time
import unittest
import importlib.util

from pathlib import Path
from datetime import datetime, timezone
from contextlib import redirect_stdout, redirect_stderr


# ==========================================
# PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

TEST_DIR = Path(__file__).resolve().parent

REPORT_DIR = TEST_DIR / "reports"

sys.path.insert(0, str(PROJECT_ROOT))


# ==========================================
# REGRESSION TEST CONFIGURATION
# ==========================================

TEST_SUITES = [

    (
        "Waveform Buffer",
        "test_waveform_buffer.py",
        12
    ),

    (
        "GEOFON Message Builder",
        "test_geofon_message_builder.py",
        9
    ),

    (
        "Kafka Publisher",
        "test_geofon_kafka_publisher.py",
        14
    ),

    (
        "Live Producer Integration",
        "test_geofon_live_integration.py",
        12
    ),

    (
        "Session Summary",
        "test_geofon_session_summary.py",
        10
    ),

    (
        "CLI Integration",
        "test_geofon_live_cli.py",
        14
    )
]


# ==========================================
# LOAD TEST MODULE
# ==========================================

def load_test_module(file_name):

    file_path = TEST_DIR / file_name

    if not file_path.is_file():

        raise FileNotFoundError(file_path)

    module_name = file_path.stem

    spec = importlib.util.spec_from_file_location(
        module_name,
        file_path
    )

    if spec is None or spec.loader is None:

        raise ImportError(
            f"Cannot load module: {file_name}"
        )

    module = importlib.util.module_from_spec(spec)

    sys.modules[module_name] = module

    spec.loader.exec_module(module)

    return module


# ==========================================
# EXECUTE TEST SUITE
# ==========================================

def run_test_suite(
    suite_name,
    file_name,
    expected_tests
):

    start_time = time.perf_counter()

    output = io.StringIO()

    result_data = {

        "suite": suite_name,

        "file": file_name,

        "expected_tests": expected_tests,

        "executed_tests": 0,

        "passed_tests": 0,

        "failures": 0,

        "errors": 0,

        "skipped": 0,

        "unexpected_successes": 0,

        "expected_failures": 0,

        "duration_seconds": 0.0,

        "status": "FAIL",

        "error_message": None
    }

    try:

        with redirect_stdout(output):

            with redirect_stderr(output):

                module = load_test_module(
                    file_name
                )

                suite = (
                    unittest.defaultTestLoader
                    .loadTestsFromModule(module)
                )

                runner = unittest.TextTestRunner(
                    stream=output,
                    verbosity=2
                )

                result = runner.run(suite)

        result_data["executed_tests"] = (
            result.testsRun
        )

        result_data["failures"] = (
            len(result.failures)
        )

        result_data["errors"] = (
            len(result.errors)
        )

        result_data["skipped"] = (
            len(result.skipped)
        )

        result_data["expected_failures"] = (
            len(result.expectedFailures)
        )

        result_data["unexpected_successes"] = (
            len(result.unexpectedSuccesses)
        )

        result_data["passed_tests"] = max(

            0,

            result.testsRun
            - len(result.failures)
            - len(result.errors)
            - len(result.skipped)
            - len(result.expectedFailures)
            - len(result.unexpectedSuccesses)
        )

        if (

            result.wasSuccessful()

            and result.testsRun == expected_tests

            and result_data["passed_tests"]
            == expected_tests

        ):

            result_data["status"] = "PASS"

    except Exception as error:

        result_data["error_message"] = (
            f"{type(error).__name__}: {error}"
        )

    finally:

        result_data["duration_seconds"] = round(

            time.perf_counter() - start_time,

            4
        )

    # Display concise test result

    print(

        f"[{result_data['status']}] "

        f"{suite_name:<30} | "

        f"{result_data['passed_tests']:>2}/"

        f"{expected_tests:<2} | "

        f"{result_data['duration_seconds']:.4f} s"
    )

    # Display detailed logs only on failure

    if result_data["status"] != "PASS":

        print("\n--- FAILURE DETAILS ---")

        if result_data["error_message"]:

            print(
                result_data["error_message"]
            )

        print(output.getvalue())

        print("--- END FAILURE DETAILS ---\n")

    return result_data


# ==========================================
# SAVE REGRESSION REPORT
# ==========================================

def save_report(report):

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    timestamp = datetime.now(
        timezone.utc
    ).strftime("%Y%m%d_%H%M%S_%f")

    report_path = (

        REPORT_DIR

        / f"geofon_regression_{timestamp}.json"
    )

    with report_path.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(

            report,

            file,

            indent=4,

            ensure_ascii=False,

            allow_nan=False
        )

    return report_path


# ==========================================
# MAIN REGRESSION TEST
# ==========================================

def main():

    start_time = time.perf_counter()

    print("=" * 75)

    print("GEOFON LIVE PRODUCER REGRESSION TEST")

    print("=" * 75)

    print("Python version:", sys.version.split()[0])

    print("Test suites:", len(TEST_SUITES))

    print(

        "Expected test cases:",

        sum(item[2] for item in TEST_SUITES)
    )

    print("-" * 75)

    suite_results = []

    for suite_name, file_name, expected_tests in TEST_SUITES:

        result = run_test_suite(

            suite_name,

            file_name,

            expected_tests
        )

        suite_results.append(result)

    # ======================================
    # AGGREGATE RESULTS
    # ======================================

    expected_tests = sum(

        item["expected_tests"]

        for item in suite_results
    )

    executed_tests = sum(

        item["executed_tests"]

        for item in suite_results
    )

    passed_tests = sum(

        item["passed_tests"]

        for item in suite_results
    )

    failures = sum(

        item["failures"]

        for item in suite_results
    )

    errors = sum(

        item["errors"]

        for item in suite_results
    )

    skipped = sum(

        item["skipped"]

        for item in suite_results
    )

    passed_suites = sum(

        item["status"] == "PASS"

        for item in suite_results
    )

    duration = round(

        time.perf_counter() - start_time,

        4
    )

    all_passed = (

        passed_suites == len(TEST_SUITES)

        and executed_tests == expected_tests

        and passed_tests == expected_tests

        and failures == 0

        and errors == 0

        and skipped == 0
    )

    final_result = (

        "PASS" if all_passed else "FAIL"
    )

    report = {

        "timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "python_version": sys.version.split()[0],

        "total_suites": len(TEST_SUITES),

        "passed_suites": passed_suites,

        "expected_tests": expected_tests,

        "executed_tests": executed_tests,

        "passed_tests": passed_tests,

        "failures": failures,

        "errors": errors,

        "skipped": skipped,

        "duration_seconds": duration,

        "final_result": final_result,

        "suite_results": suite_results
    }

    # ======================================
    # DISPLAY FINAL SUMMARY
    # ======================================

    print("-" * 75)

    print("REGRESSION TEST SUMMARY")

    print("=" * 75)

    print(

        "Passed suites:",

        f"{passed_suites}/{len(TEST_SUITES)}"
    )

    print("Expected tests:", expected_tests)

    print("Executed tests:", executed_tests)

    print("Passed tests:", passed_tests)

    print("Failures:", failures)

    print("Errors:", errors)

    print("Skipped:", skipped)

    print("Duration:", duration, "seconds")

    try:

        report_path = save_report(report)

        print("Report:", report_path)

    except OSError as error:

        print("Report saving failed:", error)

        print("FINAL RESULT: FAIL")

        return 1

    print("FINAL RESULT:", final_result)

    print("=" * 75)

    return 0 if all_passed else 1


if __name__ == "__main__":

    raise SystemExit(main())
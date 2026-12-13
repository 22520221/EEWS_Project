import os
import subprocess
import sys
import unittest
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]

CONFIG_KEYS = (
    "INPUT_TOPIC",
    "OUTPUT_TOPIC",
    "CONSUMER_GROUP",
    "AUTO_OFFSET_RESET"
)

MODULES = {
    "detector": {
        "directory": "services/p_wave_detector",
        "default": (
            "seismic_raw",
            "p_wave_results",
            "p_wave_detector_live_test",
            "latest"
        ),
        "test": (
            "offset_test_seismic_raw",
            "offset_test_p_wave_results",
            "offset_test_detector_group",
            "earliest"
        )
    },
    "archiver": {
        "directory": "services/archiver",
        "default": (
            "seismic_raw",
            "archive_events",
            "archiver_group",
            "latest"
        ),
        "test": (
            "offset_test_seismic_raw",
            "offset_test_archive_events",
            "offset_test_archiver_group",
            "earliest"
        )
    },
    "dss": {
        "directory": "services/dss",
        "default": (
            "p_wave_results",
            "alerts",
            "dss_group",
            "latest"
        ),
        "test": (
            "offset_test_p_wave_results",
            "offset_test_alerts",
            "offset_test_dss_group",
            "earliest"
        )
    }
}


class TestConsumerConfiguration(unittest.TestCase):

    def run_config_check(
        self,
        module_name,
        overrides=None,
        expected=None
    ):
        config = MODULES[module_name]

        env = os.environ.copy()

        # Remove inherited configuration
        for key in CONFIG_KEYS:
            env.pop(key, None)

        if overrides:
            env.update(overrides)

        code = (
            "import consumer as c; "
            "c.validate_config(); "
            "actual = ("
            "c.INPUT_TOPIC, "
            "c.OUTPUT_TOPIC, "
            "c.CONSUMER_GROUP, "
            "c.AUTO_OFFSET_RESET"
            "); "
            "print(actual); "
        )

        if expected is not None:
            code += (
                f"assert actual == {expected!r}, actual; "
                "print('Configuration: PASS')"
            )

        return subprocess.run(
            [sys.executable, "-c", code],
            cwd=ROOT_DIR / config["directory"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30
        )

    def assert_valid_config(
        self,
        module_name,
        overrides,
        expected
    ):
        result = self.run_config_check(
            module_name,
            overrides,
            expected
        )

        self.assertEqual(
            result.returncode,
            0,
            result.stdout + result.stderr
        )

        self.assertIn(
            "Configuration: PASS",
            result.stdout
        )

    def assert_invalid_config(
        self,
        module_name,
        overrides,
        expected_error
    ):
        result = self.run_config_check(
            module_name,
            overrides
        )

        self.assertEqual(
            result.returncode,
            1,
            result.stdout + result.stderr
        )

        self.assertIn(
            expected_error,
            result.stderr
        )

    def test_01_default_configuration(self):

        for name, config in MODULES.items():
            with self.subTest(module=name):
                self.assert_valid_config(
                    name,
                    None,
                    config["default"]
                )

    def test_02_offset_test_configuration(self):

        for name, config in MODULES.items():
            with self.subTest(module=name):

                overrides = dict(
                    zip(CONFIG_KEYS, config["test"])
                )

                self.assert_valid_config(
                    name,
                    overrides,
                    config["test"]
                )

    def test_03_invalid_offset_reset(self):

        for name in MODULES:
            with self.subTest(module=name):
                self.assert_invalid_config(
                    name,
                    {"AUTO_OFFSET_RESET": "invalid"},
                    "ValueError: AUTO_OFFSET_RESET khong hop le"
                )

    def test_04_same_input_output_topic(self):

        for name, config in MODULES.items():
            with self.subTest(module=name):

                input_topic = config["test"][0]

                self.assert_invalid_config(
                    name,
                    {
                        "INPUT_TOPIC": input_topic,
                        "OUTPUT_TOPIC": input_topic
                    },
                    "ValueError: INPUT_TOPIC va OUTPUT_TOPIC "
                    "khong duoc trung nhau"
                )

    def test_05_empty_input_topic(self):

        for name in MODULES:
            with self.subTest(module=name):
                self.assert_invalid_config(
                    name,
                    {"INPUT_TOPIC": ""},
                    "ValueError: INPUT_TOPIC khong duoc de trong"
                )

    def test_06_empty_output_topic(self):

        for name in MODULES:
            with self.subTest(module=name):
                self.assert_invalid_config(
                    name,
                    {"OUTPUT_TOPIC": ""},
                    "ValueError: OUTPUT_TOPIC khong duoc de trong"
                )

    def test_07_empty_consumer_group(self):

        for name in MODULES:
            with self.subTest(module=name):
                self.assert_invalid_config(
                    name,
                    {"CONSUMER_GROUP": ""},
                    "ValueError: CONSUMER_GROUP khong duoc de trong"
                )

    def test_08_none_offset_reset(self):

        for name, config in MODULES.items():
            with self.subTest(module=name):

                expected = (
                    *config["default"][:3],
                    "none"
                )

                self.assert_valid_config(
                    name,
                    {"AUTO_OFFSET_RESET": "none"},
                    expected
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
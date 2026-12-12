from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from expidite_rpi.core import api, device_health
from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.core.device_health import WARNING_STREAM_INDEX, DeviceHealth

logger = root_cfg.setup_logger("expidite")
root_cfg.ST_MODE = root_cfg.SOFTWARE_TEST_MODE.TESTING

# journald's MESSAGE field holds the *formatted* record, so setup_logger's formatter prefixes every message
# with "<name> <LEVEL> [<thread>] ". Tests must reproduce that prefix or they will not exercise the real
# input to log_warnings().
_JOURNAL_PREFIX = "bee_ops WARNING [140734573938656] "


def _entry(message: str, priority: int) -> dict[str, Any]:
    """Build a journal entry in the shape get_logs() returns."""
    return {
        "time_logged": datetime(2026, 7, 29, 17, 48, 29, tzinfo=UTC),
        "message": message,
        "process_id": 3125,
        "process_name": "run_etl_pipeline.py",
        "executable_path": "/usr/bin/python3",
        "priority": priority,
    }


class Test_log_warnings:
    def _capture(
        self, monkeypatch: pytest.MonkeyPatch, entries: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Run log_warnings() over `entries` and return the rows it forwarded to the WARNING stream."""
        captured: list[dict[str, Any]] = []

        def fake_log(stream_index: int, sensor_data: dict[str, Any]) -> None:
            assert stream_index == WARNING_STREAM_INDEX
            captured.append(sensor_data)

        monkeypatch.setattr(root_cfg, "running_on_rpi", True)
        monkeypatch.setattr(device_health, "get_logs", lambda **_kwargs: entries)
        health = DeviceHealth()
        monkeypatch.setattr(health, "log", fake_log)
        health.log_warnings()
        return captured

    @pytest.mark.unittest
    def test_tagged_warning_is_captured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A RAISE_WARN logged at WARNING level must reach the WARNING datastream.

        Regression test: the tag sits mid-message behind the formatter prefix, so anchoring the match at the
        start of the message dropped every warning-level fault (priority 4 also fails the <=3 fallback).
        """
        logger.info("Run test_tagged_warning_is_captured test")
        message = (
            f"{_JOURNAL_PREFIX}{api.RAISE_WARN_TAG}_2ccf6791818a: \n"
            "ETL Helper Error Report for agrocare001:\n"
            "- Environmental data unavailable; HIVE-ENRICHED output will have empty env columns"
        )
        captured = self._capture(monkeypatch, [_entry(message, priority=4)])

        assert len(captured) == 1
        assert captured[0]["message"] == message
        # Recorded as journald reported it - the tag decides capture, it does not change the priority.
        assert captured[0]["priority"] == 4

    @pytest.mark.unittest
    def test_tagged_error_priority_is_unchanged(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A tagged ERROR is captured on priority alone, and is not escalated by the tag."""
        logger.info("Run test_tagged_error_priority_is_unchanged test")
        message = f"{_JOURNAL_PREFIX}{api.RAISE_WARN_TAG}_2ccf6791818a: Failed to get telemetry"
        captured = self._capture(monkeypatch, [_entry(message, priority=3)])

        assert len(captured) == 1
        assert captured[0]["priority"] == 3

    @pytest.mark.unittest
    def test_tagged_info_is_not_captured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The tag only promotes WARNING-level records; below that, priority still governs."""
        logger.info("Run test_tagged_info_is_not_captured test")
        message = f"{_JOURNAL_PREFIX}{api.RAISE_WARN_TAG}_2ccf6791818a: fyi"
        captured = self._capture(monkeypatch, [_entry(message, priority=6)])

        assert captured == []

    @pytest.mark.unittest
    def test_untagged_records_follow_priority(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Untagged records are captured on priority alone (<=3) and keep their priority unchanged."""
        logger.info("Run test_untagged_records_follow_priority test")
        captured = self._capture(
            monkeypatch,
            [
                _entry(f"{_JOURNAL_PREFIX}some unrelated error", priority=3),
                _entry(f"{_JOURNAL_PREFIX}camera settled slowly", priority=4),
                _entry(f"{_JOURNAL_PREFIX}Combining processed chunks...", priority=6),
            ],
        )

        assert len(captured) == 1
        assert captured[0]["message"].endswith("some unrelated error")
        assert captured[0]["priority"] == 3


def _fake_cooling_fan(root: Path, pwm: int | None, rpm: int | None) -> Path:
    """Build a fake /sys/devices/platform/cooling_fan tree under `root` and return the cooling_fan dir.

    With pwm and rpm both None the hwmon directory is not created, as on a device with no fan detected.
    """
    cooling_fan_dir = root / "cooling_fan"
    cooling_fan_dir.mkdir()
    if pwm is not None and rpm is not None:
        hwmon_dir = cooling_fan_dir / "hwmon" / "hwmon3"
        hwmon_dir.mkdir(parents=True)
        (hwmon_dir / "pwm1").write_text(f"{pwm}\n")
        (hwmon_dir / "fan1_input").write_text(f"{rpm}\n")
    return cooling_fan_dir


class Test_read_fan_rpm:
    @pytest.mark.unittest
    def test_spinning_fan_reports_rpm(self, tmp_path: Path) -> None:
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=175, rpm=2612)
        assert device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=0) == "2612"

    @pytest.mark.unittest
    def test_undriven_fan_reports_off(self, tmp_path: Path) -> None:
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=0, rpm=0)
        assert device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=0) == device_health.FAN_OFF

    @pytest.mark.unittest
    def test_missing_hwmon_reports_none(self, tmp_path: Path) -> None:
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=None, rpm=None)
        assert device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=0) == "none"

    @pytest.mark.unittest
    def test_missing_cooling_fan_node_reports_none(self, tmp_path: Path) -> None:
        assert device_health.read_fan_rpm(tmp_path / "cooling_fan", recheck_seconds=0) == "none"

    @pytest.mark.unittest
    def test_driven_fan_at_zero_rpm_is_rechecked_and_reports_zero(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        sleeps: list[float] = []
        monkeypatch.setattr(device_health, "sleep", sleeps.append)
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=175, rpm=0)

        assert device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=3.0) == "0"
        assert sleeps == [3.0]

    @pytest.mark.unittest
    def test_driven_fan_that_spins_up_on_recheck_reports_rpm(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=175, rpm=0)
        fan1_input = cooling_fan_dir / "hwmon" / "hwmon3" / "fan1_input"
        monkeypatch.setattr(device_health, "sleep", lambda _seconds: fan1_input.write_text("2580\n"))

        assert device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=3.0) == "2580"

    @pytest.mark.unittest
    def test_spinning_fan_is_not_rechecked(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        sleeps: list[float] = []
        monkeypatch.setattr(device_health, "sleep", sleeps.append)
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=175, rpm=2612)

        device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=3.0)
        assert sleeps == []

    @pytest.mark.unittest
    def test_unreadable_files_report_blank(self, tmp_path: Path) -> None:
        cooling_fan_dir = _fake_cooling_fan(tmp_path, pwm=175, rpm=2612)
        (cooling_fan_dir / "hwmon" / "hwmon3" / "pwm1").write_text("garbage\n")
        assert device_health.read_fan_rpm(cooling_fan_dir, recheck_seconds=0) == ""


class Test_fan_heart_field:
    @pytest.mark.unittest
    def test_fan_rpm_follows_cpu_temperature(self) -> None:
        fields = device_health.HEART_FIELDS
        assert fields.index("fan_rpm") == fields.index("cpu_temperature") + 1

    @pytest.mark.unittest
    def test_fan_rpm_is_blank_off_rpi(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(root_cfg, "running_on_rpi", False)
        health = DeviceHealth().get_health()
        assert list(health.keys()).count("fan_rpm") == 1
        assert health["fan_rpm"] == ""


class Test_check_fan:
    def _warnings(
        self, monkeypatch: pytest.MonkeyPatch, fan_expected: bool
    ) -> tuple[DeviceHealth, list[str]]:
        """Return a DeviceHealth with fan_expected set as given, and the list its fan warnings go to."""
        warnings: list[str] = []
        monkeypatch.setattr(root_cfg.my_device, "fan_expected", fan_expected)
        monkeypatch.setattr(device_health.logger, "warning", warnings.append)
        return DeviceHealth(), warnings

    def _set_today(self, monkeypatch: pytest.MonkeyPatch, day: int) -> None:
        monkeypatch.setattr(api, "utc_now", lambda: datetime(2026, 12, day, 10, 0, tzinfo=UTC))

    @pytest.mark.unittest
    @pytest.mark.parametrize(
        ("fan_rpm", "expected_text"),
        [("0", "Fan detected and driven but not spinning (0 rpm)"), ("none", "No fan detected at boot")],
    )
    def test_fault_raises_tagged_warning(
        self, monkeypatch: pytest.MonkeyPatch, fan_rpm: str, expected_text: str
    ) -> None:
        health, warnings = self._warnings(monkeypatch, fan_expected=True)
        health.check_fan(fan_rpm)

        assert len(warnings) == 1
        assert api.RAISE_WARN_TAG in warnings[0]
        assert expected_text in warnings[0]

    @pytest.mark.unittest
    @pytest.mark.parametrize("fan_rpm", ["2612", "off", ""])
    def test_healthy_states_raise_nothing(self, monkeypatch: pytest.MonkeyPatch, fan_rpm: str) -> None:
        health, warnings = self._warnings(monkeypatch, fan_expected=True)
        health.check_fan(fan_rpm)
        assert warnings == []

    @pytest.mark.unittest
    @pytest.mark.parametrize("fan_rpm", ["0", "none"])
    def test_no_warning_when_fan_not_expected(self, monkeypatch: pytest.MonkeyPatch, fan_rpm: str) -> None:
        health, warnings = self._warnings(monkeypatch, fan_expected=False)
        health.check_fan(fan_rpm)
        assert warnings == []

    @pytest.mark.unittest
    def test_warning_raised_at_most_once_a_day(self, monkeypatch: pytest.MonkeyPatch) -> None:
        health, warnings = self._warnings(monkeypatch, fan_expected=True)

        self._set_today(monkeypatch, 4)
        health.check_fan("0")
        health.check_fan("none")
        health.check_fan("0")
        assert len(warnings) == 1

        self._set_today(monkeypatch, 5)
        health.check_fan("0")
        health.check_fan("0")
        assert len(warnings) == 2

    @pytest.mark.unittest
    def test_log_health_checks_fan(self, monkeypatch: pytest.MonkeyPatch) -> None:
        health, warnings = self._warnings(monkeypatch, fan_expected=True)
        monkeypatch.setattr(health, "get_health", lambda: dict.fromkeys(device_health.HEART_FIELDS, "none"))
        monkeypatch.setattr(health, "log", lambda _stream_index, _sensor_data: None)

        health.log_health()
        assert len(warnings) == 1


# Abridged `vcgencmd pmic_read_adc` output from a Pi 5.
_PMIC_OUTPUT = """\
 3V7_WL_SW_A current(0)=0.10000000A
   3V3_SYS_A current(1)=0.20000000A
  VDD_CORE_A current(7)=2.00000000A
 3V7_WL_SW_V volt(8)=3.70000000V
   3V3_SYS_V volt(9)=3.30000000V
  VDD_CORE_V volt(15)=0.80000000V
     EXT5V_V volt(24)=5.12416000V
"""


class Test_parse_pmic_read_adc:
    @pytest.mark.unittest
    def test_sums_current_times_voltage_and_reads_input_voltage(self) -> None:
        # 0.1 * 3.7 + 0.2 * 3.3 + 2.0 * 0.8 = 0.37 + 0.66 + 1.6 = 2.63 W
        assert device_health.parse_pmic_read_adc(_PMIC_OUTPUT) == ("2.63", "5.124")

    @pytest.mark.unittest
    def test_rail_without_a_voltage_is_left_out(self) -> None:
        output = "  VDD_CORE_A current(7)=2.00000000A\n  DDR_VDD2_A current(3)=1.00000000A\n"
        output += "  VDD_CORE_V volt(15)=0.80000000V\n"
        assert device_health.parse_pmic_read_adc(output) == ("1.60", "")

    @pytest.mark.unittest
    @pytest.mark.parametrize("output", ["", 'error=1 error_msg="Command not registered"', "garbage\n"])
    def test_unreadable_output_gives_blanks(self, output: str) -> None:
        assert device_health.parse_pmic_read_adc(output) == ("", "")


class Test_pmic_heart_fields:
    @pytest.mark.unittest
    def test_pmic_fields_follow_power_status(self) -> None:
        fields = device_health.HEART_FIELDS
        assert fields.index("pmic_power_w") == fields.index("power_status") + 1
        assert fields.index("input_voltage") == fields.index("power_status") + 2

    @pytest.mark.unittest
    def test_pmic_fields_are_blank_off_rpi(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(root_cfg, "running_on_rpi", False)
        health = DeviceHealth().get_health()
        assert health["pmic_power_w"] == ""
        assert health["input_voltage"] == ""

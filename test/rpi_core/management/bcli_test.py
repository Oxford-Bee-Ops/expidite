import shlex
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, call

import click
import pytest

from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.core import device_health
from expidite_rpi.core.device_config_objects import SystemCfg
from expidite_rpi.core.edge_orchestrator import EdgeOrchestrator
from expidite_rpi.management import bcli

pytestmark = pytest.mark.unittest


@pytest.fixture
def menu() -> bcli.InteractiveMenu:
    """Exercise menu behavior without initializing sensors or cloud connections."""
    return bcli.InteractiveMenu.__new__(bcli.InteractiveMenu)


@pytest.mark.parametrize(
    ("menu_name", "action_names"),
    [
        (
            "interactive_menu",
            (
                "view_rpi_core_config",
                "view_status",
                "validate_device",
                "sensing_menu",
                "maintenance_menu",
                "debug_menu",
            ),
        ),
        ("sensing_menu", ("trigger_sensing",)),
        (
            "debug_menu",
            (
                "run_network_test",
                "journalctl",
                "display_errors",
                "display_rpi_core_logs",
                "display_sensor_logs",
                "display_score_logs",
                "display_running_processes",
                "show_recordings",
                "show_crontab_entries",
                "nmap_ping_scan",
            ),
        ),
        (
            "maintenance_menu",
            (
                "update_software",
                "enable_rpi_connect",
                "review_mode",
                "start_rpi_core",
                "stop_rpi_core",
                "stop_rpi_core",
                "reboot_device",
                "update_storage_key",
            ),
        ),
    ],
)
def test_menu_choices_preserve_command_dispatch(
    menu: bcli.InteractiveMenu,
    menu_name: str,
    action_names: tuple[str, ...],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    actions = Mock()
    for name in set(action_names):
        monkeypatch.setattr(menu, name, getattr(actions, name))
    monkeypatch.setattr(bcli, "check_if_setup_required", Mock())
    prompt = Mock(side_effect=[*range(1, len(action_names) + 1), 0])
    monkeypatch.setattr(click, "prompt", prompt)

    getattr(menu, menu_name)()

    expected = []
    for index, name in enumerate(action_names, start=1):
        if name == "stop_rpi_core":
            expected.append(getattr(call, name)(pkill=index == 6))
        else:
            expected.append(getattr(call, name)())
    assert actions.mock_calls == expected
    assert prompt.call_count == len(action_names) + 1


def test_submenu_back_returns_to_main_menu(
    menu: bcli.InteractiveMenu, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sensing = Mock()
    status = Mock()
    monkeypatch.setattr(menu, "trigger_sensing", sensing)
    monkeypatch.setattr(menu, "view_status", status)
    monkeypatch.setattr(bcli, "check_if_setup_required", Mock())
    monkeypatch.setattr(click, "prompt", Mock(side_effect=[4, 1, 0, 2, 0]))

    menu.interactive_menu()

    sensing.assert_called_once_with()
    status.assert_called_once_with()
    output = capsys.readouterr().out
    assert output.count("Main Menu:") == 3
    assert output.count("Sensing Menu:") == 2
    assert "0. Back to Main Menu" in output
    assert output.endswith("Exiting...\n")


def test_invalid_choices_retry_and_default_choice_returns(
    menu: bcli.InteractiveMenu, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    sensing = Mock()
    monkeypatch.setattr(menu, "trigger_sensing", sensing)
    prompt = Mock(side_effect=[ValueError("invalid input"), -1, 2, 0])
    monkeypatch.setattr(click, "prompt", prompt)

    menu.sensing_menu()

    sensing.assert_not_called()
    output = capsys.readouterr().out
    assert output.count("Invalid input. Please enter a number.") == 1
    assert output.count("Invalid choice. Please try again.") == 2
    assert prompt.call_args_list == [call("\nEnter your choice", type=int, default=0)] * 4


def test_menu_abort_propagates(menu: bcli.InteractiveMenu, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(click, "prompt", Mock(side_effect=click.Abort))
    with pytest.raises(click.Abort):
        menu.sensing_menu()


@pytest.mark.parametrize("platform", ["windows", "macos"])
def test_journal_platform_check_preserves_prompt_order(
    menu: bcli.InteractiveMenu,
    platform: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(root_cfg, "running_on_linux", False)
    monkeypatch.setattr(root_cfg, "running_on_windows", platform == "windows")
    monkeypatch.setattr(root_cfg, "running_on_macos", platform == "macos")
    getchar = Mock(return_value="n")
    monkeypatch.setattr(click, "getchar", getchar)
    process = Mock()
    process.stdout.readline.side_effect = KeyboardInterrupt
    popen = Mock(return_value=process)
    monkeypatch.setattr(bcli.subprocess, "Popen", popen)

    menu.journalctl()

    getchar.assert_called_once_with()
    output = capsys.readouterr().out
    assert output.startswith("Do you want to filter the logs? (y/n)\nn\nPress Ctrl+C to exit...\n\n")
    if platform == "windows":
        popen.assert_not_called()
        assert output.endswith("This command only works on Linux. Exiting...\n")
    else:
        popen.assert_called_once_with(
            ["journalctl", "-f"], stdout=bcli.subprocess.PIPE, stderr=bcli.subprocess.PIPE
        )
        assert "This command only works on Linux" not in output


@pytest.mark.parametrize(
    "command", ["display_errors", "display_rpi_core_logs", "display_sensor_logs", "display_score_logs"]
)
def test_log_commands_remain_available_on_macos(
    menu: bcli.InteractiveMenu, command: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(root_cfg, "running_on_linux", False)
    monkeypatch.setattr(root_cfg, "running_on_windows", False)
    monkeypatch.setattr(root_cfg, "running_on_macos", True)
    logs = Mock(return_value=[])
    monkeypatch.setattr(device_health, "get_logs", logs)
    monkeypatch.setattr(bcli.utils, "run_cmd", Mock(return_value=""))

    getattr(menu, command)()

    logs.assert_called_once()


@pytest.mark.parametrize(
    "command", ["enable_rpi_connect", "show_crontab_entries", "reboot_device", "run_network_test"]
)
def test_rpi_guard_blocks_on_other_linux_hosts(
    menu: bcli.InteractiveMenu,
    command: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(root_cfg, "running_on_linux", True)
    monkeypatch.setattr(root_cfg, "running_on_rpi", False)
    monkeypatch.setattr(root_cfg, "system_cfg", None)
    monkeypatch.setattr(click, "getchar", Mock(side_effect=AssertionError("Must not prompt")))

    getattr(menu, command)()

    preambles = {
        "enable_rpi_connect": "Enabling RPi Connect service...\n",
        "show_crontab_entries": f"{bcli.dash_line}\n# CRONTAB ENTRIES\n{bcli.dash_line}\n\n",
        "reboot_device": "",
        "run_network_test": f"{bcli.dash_line}\n# NETWORK INFO\n{bcli.dash_line}\n",
    }
    assert capsys.readouterr().out == f"{preambles[command]}This command only works on a Raspberry Pi\n"


@pytest.mark.parametrize("missing_config", [True, False])
@pytest.mark.parametrize(
    "command", ["display_running_processes", "update_software", "validate_device", "run_network_test"]
)
def test_config_guard_handles_missing_and_invalid_config(
    menu: bcli.InteractiveMenu,
    command: str,
    missing_config: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(root_cfg, "running_on_linux", True)
    monkeypatch.setattr(root_cfg, "running_on_windows", False)
    monkeypatch.setattr(root_cfg, "running_on_rpi", True)
    monkeypatch.setattr(root_cfg, "system_cfg", None if missing_config else SystemCfg(is_valid=False))

    getattr(menu, command)()

    prefix = "ERROR: " if command == "validate_device" else ""
    preambles = {
        "display_running_processes": "",
        "update_software": "Running update to get latest code...\n",
        "validate_device": f"{bcli.dash_line}\n# VALIDATE DEVICE\n{bcli.dash_line}\n",
        "run_network_test": f"{bcli.dash_line}\n# NETWORK INFO\n{bcli.dash_line}\n",
    }
    assert capsys.readouterr().out == (
        f"{preambles[command]}{prefix}System.cfg is not set. Please check your installation.\n"
    )


def test_guard_reads_configuration_at_call_time(
    menu: bcli.InteractiveMenu, monkeypatch: pytest.MonkeyPatch
) -> None:
    processes = Mock(return_value={"example.start"})
    monkeypatch.setattr(bcli.utils, "check_running_processes", processes)
    monkeypatch.setattr(root_cfg, "system_cfg", None)
    menu.display_running_processes()
    processes.assert_not_called()

    monkeypatch.setattr(root_cfg, "system_cfg", SystemCfg(is_valid=True, my_start_script="example.start"))
    menu.display_running_processes()
    processes.assert_called_once_with(search_string="example.start")


def test_default_startup_remains_available_without_config(
    menu: bcli.InteractiveMenu, monkeypatch: pytest.MonkeyPatch
) -> None:
    core = Mock()
    monkeypatch.setattr(menu, "sc", core, raising=False)
    monkeypatch.setattr(root_cfg, "system_cfg", None)
    monkeypatch.setattr(root_cfg, "running_on_linux", False)
    monkeypatch.setattr(root_cfg, "running_on_rpi", False)
    monkeypatch.setattr(click, "getchar", Mock(return_value="y"))

    menu.start_rpi_core()

    core.start.assert_called_once_with()


@pytest.mark.parametrize("my_start_script", ["no_such_module", "no_such_package.start"])
def test_start_reports_unresolvable_start_script(
    menu: bcli.InteractiveMenu,
    my_start_script: str,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(root_cfg, "system_cfg", SystemCfg(is_valid=True, my_start_script=my_start_script))
    monkeypatch.setattr(root_cfg, "running_on_rpi", False)
    live_echo = Mock()
    monkeypatch.setattr(bcli, "run_cmd_live_echo", live_echo)

    menu.start_rpi_core()

    assert f"Module {my_start_script} not resolvable" in capsys.readouterr().out
    live_echo.assert_not_called()


def test_start_does_not_import_start_script(
    menu: bcli.InteractiveMenu,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Importing the start script would load RpiCore into the long-running management service.
    (tmp_path / "start_script_pkg").mkdir()
    (tmp_path / "start_script_pkg" / "__init__.py").write_text("")
    (tmp_path / "start_script_pkg" / "start.py").write_text("raise AssertionError('start script imported')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(
        root_cfg, "system_cfg", SystemCfg(is_valid=True, my_start_script="start_script_pkg.start")
    )
    monkeypatch.setattr(root_cfg, "running_on_rpi", False)
    monkeypatch.setattr(bcli, "_non_windows_requirement", Mock(return_value="Stop before starting anything"))

    menu.start_rpi_core()

    assert "Starting RpiCore (start_script_pkg.start)..." in capsys.readouterr().out
    assert "start_script_pkg.start" not in sys.modules


def test_command_helpers_still_return_platform_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(root_cfg, "running_on_rpi", False)
    assert bcli.run_cmd("unused") == "This command only works on a Raspberry Pi"
    assert bcli.run_cmd_live_echo("unused") == "This command only works on a Raspberry Pi"


def test_display_errors_prints_journal_cross_check_with_same_cutoff(
    menu: bcli.InteractiveMenu, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    now = datetime(2026, 10, 6, 15, 30, 45, 123456, tzinfo=UTC)
    logs = Mock(return_value=[])
    run_cmd = Mock(return_value="Example error from the journal\nAnother error")
    monkeypatch.setattr(root_cfg, "running_on_windows", False)
    monkeypatch.setattr(bcli.api, "utc_now", Mock(return_value=now))
    monkeypatch.setattr(device_health, "get_logs", logs)
    monkeypatch.setattr(bcli.utils, "run_cmd", run_cmd)

    menu.display_errors()

    logs.assert_called_once_with(since=now - timedelta(hours=4), min_priority=4)
    run_cmd.assert_called_once()
    assert shlex.split(run_cmd.call_args.args[0]) == [
        "journalctl",
        "--since",
        "2026-10-06 11:30:45.123456 UTC",
        "--no-pager",
    ]
    assert run_cmd.call_args.kwargs == {"ignore_errors": True, "grep_strs": ["error"]}
    output = capsys.readouterr().out
    assert output.endswith("Example error from the journal\nAnother error\n")
    assert output.index("# ERROR LOGS (journalctl grep check)") < output.index("Example error")


@pytest.mark.parametrize("validation_fails", [False, True])
def test_validation_reports_pass_or_fail(
    menu: bcli.InteractiveMenu,
    validation_fails: bool,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(root_cfg, "system_cfg", SystemCfg(is_valid=True))
    monkeypatch.setattr(root_cfg, "running_on_rpi", True)
    monkeypatch.setattr(bcli, "run_cmd", Mock(return_value="Signed in: yes"))
    monkeypatch.setattr(device_health, "get_logs", Mock(return_value=[]))
    orchestrator = Mock(dp_trees=[])
    if validation_fails:
        orchestrator.load_config.side_effect = RuntimeError("Example validation failure")
    monkeypatch.setattr(EdgeOrchestrator, "get_instance", Mock(return_value=orchestrator))

    menu.validate_device()

    expected_result = "FAIL" if validation_fails else "PASS"
    assert f"### {expected_result} ###" in capsys.readouterr().out


I2CDETECT_OUTPUT = """\
     0  1  2  3  4  5  6  7  8  9  a  b  c  d  e  f
00:                         -- -- -- -- -- -- -- --
10: -- -- -- -- -- -- -- -- -- -- -- -- -- -- -- --
20: -- -- -- -- -- -- -- -- -- -- -- -- -- -- -- --
30: -- -- -- -- -- -- -- -- -- -- -- -- -- -- -- --
40: -- -- -- -- 44 -- -- -- -- -- 4a -- -- -- -- --
50: -- -- -- -- -- -- -- -- -- -- -- -- -- -- -- --
60: -- -- -- -- -- -- -- -- UU -- -- -- -- -- -- --
70: -- -- -- -- -- -- -- --
"""


def test_parse_i2cdetect_reads_cells_by_position() -> None:
    # 0x4a needs lowercase matching; 0x40/0x10 must not match the row labels; UU counts as present.
    assert bcli.parse_i2cdetect(I2CDETECT_OUTPUT) == {0x44, 0x4A, 0x68}


@pytest.mark.parametrize(
    "output", ["", "Error: /usr/sbin/i2cdetect: not found", "This command only works on a Raspberry Pi"]
)
def test_parse_i2cdetect_handles_failed_command(output: str) -> None:
    assert bcli.parse_i2cdetect(output) == set()

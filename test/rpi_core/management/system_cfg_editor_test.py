from __future__ import annotations

from pathlib import Path

import pytest

from expidite_rpi.core.device_config_objects import SystemCfg
from expidite_rpi.management import system_cfg_editor

pytestmark = pytest.mark.unittest

_CFG = """# Comment about the repo
my_git_repo_url="github.com/example/repo.git"
# Enable Bluetooth on the Raspberry Pi.
enable_bluetooth="Yes"
manage_leds=No
"""


@pytest.fixture
def cfg_file(tmp_path: Path) -> Path:
    path = tmp_path / "system.cfg"
    path.write_text(_CFG, encoding="utf-8")
    return path


def _ask(cfg_file: Path, **payload: object) -> dict[str, object]:
    return system_cfg_editor.handle_request(payload, path=cfg_file)


def _write(cfg_file: Path, field: str, value: str) -> dict[str, object]:
    return _ask(cfg_file, action="write", field=field, value=value)


def _loaded(cfg_file: Path) -> SystemCfg:
    """The file as RpiCore loads it."""
    return SystemCfg(_env_file=cfg_file, _env_file_encoding="utf-8")  # type: ignore[call-arg]


class TestTheFieldsOnOffer:
    def test_the_exact_lists(self) -> None:
        # The portal keeps a copy (SYSTEM_CFG_YES_NO_FIELDS, SYSTEM_CFG_BRANCH_FIELDS,
        # SYSTEM_CFG_BRANCH_PATTERN and SYSTEM_CFG_READ_ONLY_FIELDS in expidite-portal's iot_hub_client.py). A
        # change here must be made there too.
        assert {
            "enable_volatile_logs",
            "auto_start",
            "enable_firewall",
            "enable_i2c",
            "enable_bluetooth",
            "manage_leds",
        } == system_cfg_editor.YES_NO_FIELDS
        assert {"expidite_git_branch", "my_git_branch"} == system_cfg_editor.BRANCH_FIELDS
        part = r"[A-Za-z0-9_][A-Za-z0-9_\-]*(?:\.[A-Za-z0-9_\-]+)*(?<!\.lock)"
        assert rf"{part}(?:\/{part})*" == system_cfg_editor.BRANCH_PATTERN
        assert {"auto_start_management_service"} == system_cfg_editor.READ_ONLY_FIELDS

    def test_every_field_is_a_system_cfg_setting(self) -> None:
        assert set(SystemCfg.model_fields) >= system_cfg_editor.READABLE_FIELDS

    @pytest.mark.parametrize("value", ["Yes", "No"])
    def test_auto_start_management_service_can_never_be_written(self, cfg_file: Path, value: str) -> None:
        assert "error" in _write(cfg_file, "auto_start_management_service", value)
        assert cfg_file.read_text(encoding="utf-8") == _CFG

    def test_auto_start_management_service_can_be_read(self, cfg_file: Path) -> None:
        cfg_file.write_text('auto_start_management_service="Yes"\n', encoding="utf-8")
        result = _ask(cfg_file, action="read", field="auto_start_management_service")
        assert result == {"present": True, "value": "Yes"}

    @pytest.mark.parametrize(
        "field",
        [
            "my_git_repo_url",
            "venv_dir",
            "use_local_cloud",
            "is_valid",
            "",
            None,
            ["enable_i2c"],
            {"enable_i2c": 1},
        ],
    )
    def test_no_other_field_can_be_read_or_written(self, cfg_file: Path, field: object) -> None:
        assert "error" in _ask(cfg_file, action="read", field=field)
        assert "error" in _ask(cfg_file, action="write", field=field, value="No")
        assert cfg_file.read_text(encoding="utf-8") == _CFG

    @pytest.mark.parametrize("value", ["yes", "Maybe", "main", 'Yes"\nmy_git_repo_url="evil', "", 7, None])
    def test_only_yes_or_no_can_be_written(self, cfg_file: Path, value: object) -> None:
        assert "error" in _ask(cfg_file, action="write", field="enable_i2c", value=value)
        assert cfg_file.read_text(encoding="utf-8") == _CFG

    @pytest.mark.parametrize("field", ["expidite_git_branch", "my_git_branch"])
    @pytest.mark.parametrize("value", ["main", "feature/new-sensor_2", "release-1.2.3", "Yes", "a.locked"])
    def test_a_branch_name_can_be_written(self, cfg_file: Path, field: str, value: str) -> None:
        assert _write(cfg_file, field, value) == {"status": "written"}
        assert cfg_file.read_text(encoding="utf-8") == f'{_CFG}{field}="{value}"\n'
        assert getattr(_loaded(cfg_file), field) == value
        assert _ask(cfg_file, action="read", field=field) == {"present": True, "value": value}

    @pytest.mark.parametrize(
        "value",
        [
            # Not valid in git.
            "",
            "two words",
            "-delete",
            ".hidden",
            "a/.hidden",
            "a..b",
            "a//b",
            "/a",
            "a/",
            "a.",
            "a.lock",
            "a.lock/b",
            "a~1",
            "a^",
            "a:b",
            "a?",
            "a*",
            "a[b",
            "a\\b",
            "main\n",
            'main"\nmy_git_repo_url="evil',
            # Valid in git, but not safe in system.cfg, the installers or pip's URL.
            'a"b',
            "a'b",
            "$HOME",
            "${HOME}",
            "`id`",
            "a;b",
            "a@b",
            "a#1",
            "a%20b",
            "caf\u00e9",
            7,
            None,
            ["main"],
        ],
    )
    def test_nothing_else_can_be_written_as_a_branch(self, cfg_file: Path, value: object) -> None:
        assert "error" in _ask(cfg_file, action="write", field="my_git_branch", value=value)
        assert cfg_file.read_text(encoding="utf-8") == _CFG

    @pytest.mark.parametrize("action", ["remove", "delete", None])
    def test_only_read_and_write_are_actions(self, cfg_file: Path, action: object) -> None:
        assert "error" in _ask(cfg_file, action=action, field="enable_bluetooth")
        assert cfg_file.read_text(encoding="utf-8") == _CFG


class TestRead:
    def test_a_quoted_value(self, cfg_file: Path) -> None:
        assert _ask(cfg_file, action="read", field="enable_bluetooth") == {"present": True, "value": "Yes"}

    def test_an_unquoted_value(self, cfg_file: Path) -> None:
        assert _ask(cfg_file, action="read", field="manage_leds") == {"present": True, "value": "No"}

    def test_an_absent_field(self, cfg_file: Path) -> None:
        assert _ask(cfg_file, action="read", field="enable_i2c") == {"present": False}

    def test_a_commented_out_field_is_absent(self, cfg_file: Path) -> None:
        cfg_file.write_text('# enable_i2c="No"\n', encoding="utf-8")
        assert _ask(cfg_file, action="read", field="enable_i2c") == {"present": False}

    def test_an_empty_value_is_present(self, cfg_file: Path) -> None:
        cfg_file.write_text('enable_i2c=""\n', encoding="utf-8")
        assert _ask(cfg_file, action="read", field="enable_i2c") == {"present": True, "value": ""}

    @pytest.mark.parametrize(
        "text",
        [
            'enable_i2c="Yes"\nenable_i2c="No"\n',
            'ENABLE_I2C="No"\n',
            'enable_i2c="Yes"\nEnable_I2C="No"\n',
            'enable_i2c="No"  # off for now\n',
            "enable_i2c=No # off for now\n",
            "export enable_i2c=No\n",
            "  enable_i2c = 'No'  \n",
        ],
    )
    def test_reads_what_rpi_core_loads(self, cfg_file: Path, text: str) -> None:
        cfg_file.write_text(text, encoding="utf-8")
        assert _loaded(cfg_file).enable_i2c == "No"
        assert _ask(cfg_file, action="read", field="enable_i2c") == {"present": True, "value": "No"}

    def test_a_line_inside_another_settings_multi_line_value_is_not_a_setting(self, cfg_file: Path) -> None:
        cfg_file.write_text('my_git_repo_url="first\nenable_i2c=No"\n', encoding="utf-8")
        assert _ask(cfg_file, action="read", field="enable_i2c") == {"present": False}

    def test_a_missing_file_is_an_error_not_an_absent_field(self, tmp_path: Path) -> None:
        result = _ask(tmp_path / "system.cfg", action="read", field="enable_i2c")
        assert "does not exist" in str(result["error"])


class TestWrite:
    def test_replaces_the_line_in_place_and_keeps_the_rest(self, cfg_file: Path) -> None:
        assert _write(cfg_file, "enable_bluetooth", "No") == {"status": "written"}
        expected = _CFG.replace('enable_bluetooth="Yes"', 'enable_bluetooth="No"')
        assert cfg_file.read_text(encoding="utf-8") == expected
        assert _loaded(cfg_file).enable_bluetooth == "No"

    def test_appends_an_absent_field(self, cfg_file: Path) -> None:
        _write(cfg_file, "enable_i2c", "No")
        assert cfg_file.read_text(encoding="utf-8") == _CFG + 'enable_i2c="No"\n'

    def test_leaves_one_line_where_there_were_several(self, cfg_file: Path) -> None:
        cfg_file.write_text('enable_i2c="Yes"\n# middle\nenable_i2c="Yes"\n', encoding="utf-8")
        _write(cfg_file, "enable_i2c", "No")
        assert cfg_file.read_text(encoding="utf-8") == 'enable_i2c="No"\n# middle\n'

    def test_replaces_a_name_in_another_case_with_the_lowercase_one(self, cfg_file: Path) -> None:
        # The installers match names exactly, so only the lowercase name reaches them.
        cfg_file.write_text('manage_leds="Yes"\nENABLE_BLUETOOTH="No"\n', encoding="utf-8")
        _write(cfg_file, "enable_bluetooth", "Yes")
        assert cfg_file.read_text(encoding="utf-8") == 'manage_leds="Yes"\nenable_bluetooth="Yes"\n'
        assert _loaded(cfg_file).enable_bluetooth == "Yes"

    def test_leaves_another_settings_multi_line_value_alone(self, cfg_file: Path) -> None:
        text = 'my_git_repo_url="first\nenable_i2c=Yes"\nenable_i2c="Yes"\n'
        cfg_file.write_text(text, encoding="utf-8")
        _write(cfg_file, "enable_i2c", "No")
        assert (
            cfg_file.read_text(encoding="utf-8")
            == 'my_git_repo_url="first\nenable_i2c=Yes"\nenable_i2c="No"\n'
        )
        assert _loaded(cfg_file).my_git_repo_url == "first\nenable_i2c=Yes"

    def test_keeps_blank_lines_before_the_replaced_line_but_not_its_indent(self, cfg_file: Path) -> None:
        cfg_file.write_text('manage_leds="Yes"\n\n\n   enable_i2c="Yes"\n', encoding="utf-8")
        _write(cfg_file, "enable_i2c", "No")
        assert cfg_file.read_text(encoding="utf-8") == 'manage_leds="Yes"\n\n\nenable_i2c="No"\n'

    def test_keeps_windows_line_endings(self, cfg_file: Path) -> None:
        cfg_file.write_bytes(b'manage_leds="Yes"\r\nenable_i2c="Yes"\r\n')
        _write(cfg_file, "manage_leds", "No")
        assert cfg_file.read_bytes() == b'manage_leds="No"\r\nenable_i2c="Yes"\r\n'

    def test_refuses_an_edit_that_would_change_another_setting(
        self, cfg_file: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(
            system_cfg_editor, "_edited", lambda text, _field, _value: text + 'auto_start="No"\n'
        )
        assert "error" in _write(cfg_file, "enable_i2c", "No")
        assert cfg_file.read_text(encoding="utf-8") == _CFG


class TestTheFileEndsWithExactlyOneNewline:
    @pytest.mark.parametrize(
        ("before", "after"),
        [
            # A last line without a line ending, which the installers' read loop would skip.
            ('manage_leds="Yes"', 'manage_leds="Yes"\nenable_i2c="No"\n'),
            ('enable_i2c="Yes"\nmanage_leds="Yes"', 'enable_i2c="No"\nmanage_leds="Yes"\n'),
            ('manage_leds="Yes"\nenable_i2c="Yes"', 'manage_leds="Yes"\nenable_i2c="No"\n'),
            # Blank lines at the end.
            ('manage_leds="Yes"\n\n  \n\n', 'manage_leds="Yes"\nenable_i2c="No"\n'),
            ('manage_leds="Yes"\n\nenable_i2c="Yes"\n\n', 'manage_leds="Yes"\n\nenable_i2c="No"\n'),
            ("", 'enable_i2c="No"\n'),
        ],
    )
    def test_after_a_write(self, cfg_file: Path, before: str, after: str) -> None:
        cfg_file.write_text(before, encoding="utf-8")
        _write(cfg_file, "enable_i2c", "No")
        assert cfg_file.read_text(encoding="utf-8") == after

    def test_in_a_windows_file(self, cfg_file: Path) -> None:
        cfg_file.write_bytes(b'manage_leds="Yes"\r\nenable_i2c="Yes"\r\n\r\n')
        _write(cfg_file, "manage_leds", "No")
        assert cfg_file.read_bytes() == b'manage_leds="No"\r\nenable_i2c="Yes"\r\n'

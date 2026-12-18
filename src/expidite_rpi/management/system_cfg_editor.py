"""Read or write one field of ~/.expidite/system.cfg, for the portal's System Cfg button.

The portal sends the ``system_cfg`` direct method with one of:

- ``{"action": "read", "field": <field>}``: answered ``{"present": true, "value": <value>}``, or
  ``{"present": false}`` when the file does not set the field.
- ``{"action": "write", "field": <field>, "value": <value>}``: answered ``{"status": "written"}``.

Anything that cannot be done is answered ``{"error": <message>}``, which the portal shows to the user.

Only the fields below may be read or written, whatever the portal asks for. There is no remove: an absent
field does not mean the same to RpiCore (SystemCfg's default) as it does to the installers (anything but
"Yes").

The file is read exactly as RpiCore reads it: with python-dotenv, which pydantic-settings uses, names matched
whatever their case. A write splits the file with the same parser, so that only the field's own assignments
change, and comments, layout, line endings and other settings' multi-line values are kept. The result is
parsed again and written only if the field is the one setting that changed. Nothing running picks up the
change: RpiCore reads system.cfg when it starts, and the installers read it when the software is updated.
"""

from __future__ import annotations

import io
import os
import re
import tempfile
import threading
from pathlib import Path

from dotenv import dotenv_values
from dotenv.parser import parse_stream

from expidite_rpi.core import configuration as root_cfg

logger = root_cfg.setup_logger("expidite")

# The fields the portal may set to "Yes" or "No", and those it may set to the name of a git branch. The portal
# keeps its own copy of these lists and of the pattern below (SYSTEM_CFG_YES_NO_FIELDS,
# SYSTEM_CFG_BRANCH_FIELDS and SYSTEM_CFG_BRANCH_PATTERN in expidite-portal's iot_hub_client.py): change both
# together.
YES_NO_FIELDS = frozenset(
    {"enable_volatile_logs", "auto_start", "enable_firewall", "enable_i2c", "enable_bluetooth", "manage_leds"}
)
BRANCH_FIELDS = frozenset({"expidite_git_branch", "my_git_branch"})
WRITABLE_FIELDS = YES_NO_FIELDS | BRANCH_FIELDS
# A branch name: parts separated by "/", each of letters, digits, "_", "-" and single dots, not starting with
# "-" or a dot, nor ending with a dot or ".lock". Git allows more, but not everything that reads the name
# does: quotes and "$" mean something in system.cfg and to the installers, and "@", "#" and "%" in the URL the
# installers give pip.
_BRANCH_PART = r"[A-Za-z0-9_][A-Za-z0-9_\-]*(?:\.[A-Za-z0-9_\-]+)*(?<!\.lock)"
BRANCH_PATTERN = rf"{_BRANCH_PART}(?:\/{_BRANCH_PART})*"
# Fields the portal may read but never write. Anything but "Yes" in auto_start_management_service has the next
# install remove the management service, and with it IoT Hub, so that only someone with the device in hand
# could put it back. It must never be writable from here, whatever the portal sends.
READ_ONLY_FIELDS = frozenset({"auto_start_management_service"})
READABLE_FIELDS = WRITABLE_FIELDS | READ_ONLY_FIELDS
# One read-modify-write at a time, so two requests cannot each write back a file without the other's change.
_EDIT_LOCK = threading.Lock()


def handle_request(payload: dict[str, object], path: Path | None = None) -> dict[str, object]:
    """Carry out one system_cfg direct method request. ``path`` is for tests; it defaults to system.cfg."""
    cfg_file = path if path is not None else root_cfg.SYSTEM_CFG_FILE
    action = payload.get("action")
    field = payload.get("field")
    value = payload.get("value")
    refusal = _refusal(action, field, value)
    if refusal is not None:
        return {"error": refusal}
    assert isinstance(field, str)  # Checked by _refusal(); narrows the type for the checkers.

    with _EDIT_LOCK:
        try:
            # newline="" keeps Windows line endings as they are, so that only the edited text changes.
            text = cfg_file.read_text(encoding="utf-8", newline="")
        except FileNotFoundError:
            return {"error": f"{cfg_file} does not exist"}
        before = _runtime_values(text)
        current = before.get(field)
        if action == "read":
            return {"present": False} if current is None else {"present": True, "value": current}

        assert isinstance(value, str)  # Checked by _refusal(); narrows the type for the checkers.
        new_text = _edited(text, field, value)
        if new_text is None or _runtime_values(new_text) != {**before, field: value}:
            logger.error(f"system.cfg: writing {field} would change more than {field}; file left as it was")
            return {"error": "system.cfg could not be changed safely, so it was left as it was"}
        _replace_file(cfg_file, new_text)

    was = "absent" if current is None else f'"{current}"'
    logger.info(f'system.cfg: {field} set to "{value}" (was {was}) via IoT Hub')
    return {"status": "written"}


def _refusal(action: object, field: object, value: object) -> str | None:
    """Why the request cannot be carried out, or None if it can."""
    if action == "read":
        # A string first: a list or dict cannot be looked up in a set, and would fail with a TypeError.
        readable = isinstance(field, str) and field in READABLE_FIELDS
        return None if readable else f"{field!r} cannot be read from here"
    if action == "write":
        if not isinstance(field, str) or field not in WRITABLE_FIELDS:
            return f"{field!r} cannot be written from here"
        if field in BRANCH_FIELDS:
            allowed = isinstance(value, str) and re.fullmatch(BRANCH_PATTERN, value) is not None
        else:
            allowed = value in ("Yes", "No")
        return None if allowed else f"{value!r} is not a value {field} may be given from here"
    return f"Unknown action {action!r}"


def _runtime_values(text: str) -> dict[str, str]:
    """The settings the text gives, as RpiCore's SystemCfg reads them.

    pydantic-settings reads the file with dotenv_values() and lowercases each name (case_sensitive is off),
    the last value for a name winning. A name with no "=" has no value, so SystemCfg uses its default: it is
    left out here, as absent.
    """
    values: dict[str, str | None] = {}
    for key, value in dotenv_values(stream=io.StringIO(text)).items():
        values[key.lower()] = value
    return {key: value for key, value in values.items() if value is not None}


def _edited(text: str, field: str, value: str) -> str | None:
    """The text with every assignment to the field replaced by one, where the first was or else at the end.

    The new line names the field in lowercase, as the installers (which match names exactly) need. The text
    ends with exactly one line ending, as the installers' read loop skips a last line that has none, and blank
    lines at the end are dropped. Returns None if the parser cannot account for every character of the text.
    """
    bindings = list(parse_stream(io.StringIO(text)))
    if "".join(binding.original.string for binding in bindings) != text:
        return None
    newline = "\r\n" if "\r\n" in text else "\n"
    new_assignment = f'{field}="{value}"{newline}'

    pieces: list[str] = []
    replaced = False
    for binding in bindings:
        if binding.key is None or binding.key.lower() != field:
            pieces.append(binding.original.string)
        elif not replaced:
            # The parser counts the blank lines before an assignment as part of it: keep them.
            original = binding.original.string
            leading = original[: len(original) - len(original.lstrip())]
            pieces.append(leading[: leading.rfind("\n") + 1] + new_assignment)
            replaced = True
    while pieces and not pieces[-1].strip():
        pieces.pop()
    if pieces and not pieces[-1].endswith(("\n", "\r")):
        pieces[-1] += newline
    # Appended only now, so it neither follows blank lines nor runs on from a last line without an ending.
    if not replaced:
        pieces.append(new_assignment)
    return "".join(pieces)


def _replace_file(cfg_file: Path, text: str) -> None:
    """Write the file in one step, so a power cut leaves the old file or the new one, never half of one."""
    mode = cfg_file.stat().st_mode
    fd, temp_name = tempfile.mkstemp(dir=cfg_file.parent, prefix=f".{cfg_file.name}.")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as temp_file:
            temp_file.write(text)
            temp_file.flush()
            os.fsync(temp_file.fileno())
        os.chmod(temp_name, mode)
        os.replace(temp_name, cfg_file)
    except BaseException:
        Path(temp_name).unlink(missing_ok=True)
        raise

import datetime as dt
import shlex
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from threading import Event, Thread
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from expidite_rpi.core import api
from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.utils import utils

logger = root_cfg.setup_logger("expidite")


class Test_utils:
    @pytest.mark.unittest
    def test_display_cfg(self) -> None:
        logger.info("Run test_display_cfg test")
        assert root_cfg.my_device.display() != ""

    @pytest.mark.unittest
    def test_utc_to_str(self) -> None:
        logger.info("Run test_utc_to_str test")
        timestamp = api.utc_to_fname_str()
        assert len(timestamp) == len("20250101T010101000"), "Invalid timestamp length:" + timestamp

    @pytest.mark.unittest
    def test_utc_now(self) -> None:
        logger.info("Run test_utc_now test")
        # Get datetime_now and convert to a POSIX timestamp (float)
        dt_object = api.utc_now()
        dt_float = dt_object.timestamp()
        ts_of_float = str(datetime.fromtimestamp(dt_float, UTC))
        ts_of_dt = str(dt.datetime.now(UTC))
        print(
            "dt_float:" + str(dt_float) + " dt_float=>" + ts_of_float + "; dt.now()=>",
            ts_of_dt,
        )
        assert ts_of_float[:19] == ts_of_dt[:19], "ts_of_float and ts_of_dt are not the same"

        # Get our standard UTC timestamp and then convert it back to a POSIX timestamp (float)
        ts_of_utils_utc = api.str_to_iso(api.utc_to_fname_str(dt_float))
        print("ts_of_utils_utc:", ts_of_utils_utc, " ts_of_dt:", ts_of_dt)

    @pytest.mark.unittest
    def test_raise_warn(self) -> None:
        logger.info("Run test_raise_warn test")
        logmsg = root_cfg.RAISE_WARN() + "This is a test error message"
        logger.error(logmsg)
        assert logmsg.startswith(api.RAISE_WARN_TAG)

    @pytest.mark.unittest
    def test_run_video_cmd_uses_command_duration(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """run_video_cmd should derive its timeout from the command's own -t (milliseconds), and pass on
        cpu_usage.
        """
        captured: dict[str, float | None] = {}
        usages: list[utils.CmdCpuUsage | None] = []

        def fake_run_cmd(
            cmd: str,
            ignore_errors: bool = False,
            grep_strs: list[str] | None = None,
            timeout: float | None = None,
            *,
            cpu_usage: utils.CmdCpuUsage | None = None,
        ) -> str:
            captured["timeout"] = timeout
            usages.append(cpu_usage)
            return ""

        monkeypatch.setattr(utils, "run_cmd", fake_run_cmd)
        usage = utils.CmdCpuUsage()
        utils.run_video_cmd("rpicam-vid -o out.mp4 -t 180000", margin_s=60.0, cpu_usage=usage)
        # 180000ms = 180s, plus the 60s margin.
        assert captured["timeout"] == pytest.approx(240.0)
        assert usages == [usage]
        assert usages[0] is usage

    @pytest.mark.unittest
    def test_run_video_cmd_falls_back_to_default_when_no_t(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Commands without a -t (e.g. rpicam-still review frames) get a bounded default timeout."""
        captured: dict[str, float | None] = {}

        def fake_run_cmd(
            cmd: str,
            ignore_errors: bool = False,
            grep_strs: list[str] | None = None,
            timeout: float | None = None,
            *,
            cpu_usage: utils.CmdCpuUsage | None = None,
        ) -> str:
            captured["timeout"] = timeout
            return ""

        monkeypatch.setattr(utils, "run_cmd", fake_run_cmd)
        utils.run_video_cmd("rpicam-still -o out.jpg", default_duration_s=10.0, margin_s=60.0)
        assert captured["timeout"] == pytest.approx(70.0)

    @pytest.mark.unittest
    @pytest.mark.parametrize("measure_cpu", [False, True])
    @pytest.mark.parametrize(
        ("first_stderr", "reap_stderr", "reap_times_out", "suffix"),
        [
            (
                None,
                b"\n".join(f"line {i}".encode() for i in range(15)) + b"\n\n",
                False,
                "; last stderr: " + " | ".join(f"line {i}" for i in range(5, 15)),
            ),
            (None, b"", False, ""),
            (None, None, False, ""),
            (b"start", b"start\nstill stuck", True, "; last stderr: start | still stuck"),
            (b"start", None, True, "; last stderr: start"),
            (None, None, True, ""),
        ],
    )
    def test_run_cmd_timeout_reports_stderr_tail(
        self,
        monkeypatch: pytest.MonkeyPatch,
        first_stderr: bytes | None,
        reap_stderr: bytes | None,
        reap_times_out: bool,
        suffix: str,
        measure_cpu: bool,
    ) -> None:
        """A timed-out command is killed and raises CommandTimeoutError ending with its last stderr lines,
        taken from the reap, or from the first timeout if the reap also times out with less.
        """
        killed: list[int] = []
        reapers_closed: list[int] = []

        class FakePopen:
            pid = 1234

            def __init__(self, *_args: object, **_kwargs: object) -> None:
                self.calls = 0

            def communicate(self, timeout: float | None = None) -> tuple[bytes, bytes | None]:
                self.calls += 1
                cmd = "rpicam-vid"
                if self.calls == 1:
                    raise subprocess.TimeoutExpired(cmd, timeout or 0, stderr=first_stderr)
                if reap_times_out:
                    raise subprocess.TimeoutExpired(cmd, timeout or 0, stderr=reap_stderr)
                return b"", reap_stderr

        class FakeReaper(FakePopen):
            user_cpu_s = 0.1
            system_cpu_s = 0.2

            def close(self) -> None:
                reapers_closed.append(self.pid)

        monkeypatch.setattr(root_cfg, "ST_MODE", root_cfg.SOFTWARE_TEST_MODE.LIVE)
        monkeypatch.setattr(root_cfg, "running_on_windows", False)
        monkeypatch.setattr(subprocess, "Popen", FakePopen)
        monkeypatch.setattr(utils, "_CommandReaper", FakeReaper)
        monkeypatch.setattr(utils, "_kill_process_group", lambda p: killed.append(p.pid))

        usage = utils.CmdCpuUsage(user_cpu_s=1.0, system_cpu_s=2.0) if measure_cpu else None
        with pytest.raises(utils.CommandTimeoutError) as excinfo:
            utils.run_cmd("rpicam-vid -t 1000", timeout=1.0, cpu_usage=usage)

        assert killed == [1234]
        assert reapers_closed == ([1234] if measure_cpu else [])
        if usage is not None:
            assert usage == utils.CmdCpuUsage()
        assert str(excinfo.value) == (
            f"{root_cfg.RAISE_WARN()}Command timed out after 1.0s and was killed: rpicam-vid -t 1000{suffix}"
        )


# CPU seconds each burner command spends spinning: long enough to stand well clear of a shell's own few
# milliseconds and the clock's granularity, short enough to keep the tests quick.
BURN_CPU_S = 0.3
# The share of BURN_CPU_S a burner must be seen to use, allowing for the clock's granularity.
BURN_TOLERANCE = 0.9

# run_cmd reads CPU usage with os.wait4, which Windows does not have; there the usage is always None.
posix_only = pytest.mark.skipif(sys.platform == "win32", reason="run_cmd reports no CPU usage on Windows")


def _burn_cmd(cpu_s: float = BURN_CPU_S) -> str:
    """Return a shell command that spins for cpu_s seconds of CPU time and then prints "burnt"."""
    code = (
        "import time\n"
        "start = time.process_time()\n"
        f"while time.process_time() - start < {cpu_s}:\n"
        "    pass\n"
        "print('burnt')\n"
    )
    return f"{shlex.quote(sys.executable)} -c {shlex.quote(code)}"


def _total_cpu_s(usage: utils.CmdCpuUsage) -> float:
    """Return the user plus system CPU time in usage, which must have been filled in."""
    assert usage.user_cpu_s is not None
    assert usage.system_cpu_s is not None
    return usage.user_cpu_s + usage.system_cpu_s


@pytest.fixture
def live_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run commands for real rather than through the test-mode stub."""
    monkeypatch.setattr(root_cfg, "ST_MODE", root_cfg.SOFTWARE_TEST_MODE.LIVE)


@pytest.mark.usefixtures("live_mode")
class Test_run_cmd_cpu_usage:
    @posix_only
    @pytest.mark.unittest
    def test_measured_command_closes_pipes_on_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """If reading a command's output fails, run_cmd still closes its pipes and reports no usage."""
        started: list[subprocess.Popen[bytes]] = []

        class FailingReaper(utils._CommandReaper):
            def __init__(self, p: subprocess.Popen[bytes]) -> None:
                super().__init__(p)
                started.append(p)

            def communicate(self, timeout: float | None = None) -> tuple[bytes, bytes]:
                msg = "read failed"
                raise OSError(msg)

        monkeypatch.setattr(utils, "_CommandReaper", FailingReaper)
        usage = utils.CmdCpuUsage(user_cpu_s=1.0, system_cpu_s=2.0)

        with pytest.raises(OSError, match="read failed"):
            utils.run_cmd("echo test", cpu_usage=usage)

        (p,) = started
        p.wait(timeout=THREAD_JOIN_TIMEOUT_S)
        assert p.stdout is not None
        assert p.stdout.closed
        assert p.stderr is not None
        assert p.stderr.closed
        assert usage == utils.CmdCpuUsage()

    @posix_only
    @pytest.mark.unittest
    def test_reports_a_cpu_burning_command(self) -> None:
        """The command's CPU time is reported, and its output is returned as usual."""
        usage = utils.CmdCpuUsage()

        assert utils.run_cmd(_burn_cmd(), cpu_usage=usage) == "burnt"

        assert _total_cpu_s(usage) >= BURN_CPU_S * BURN_TOLERANCE

    @posix_only
    @pytest.mark.unittest
    def test_counts_the_shells_children(self) -> None:
        """The shell must start two burners as its own children, and wait for each: both are counted."""
        usage = utils.CmdCpuUsage()

        assert utils.run_cmd(f"{_burn_cmd()}; {_burn_cmd()}", cpu_usage=usage) == "burnt\nburnt"

        assert _total_cpu_s(usage) >= 2 * BURN_CPU_S * BURN_TOLERANCE

    @posix_only
    @pytest.mark.unittest
    def test_excludes_other_children(self, tmp_path: Path) -> None:
        """A child of this process that finishes while the command runs is not counted, as it would be in
        the change in getrusage(RUSAGE_CHILDREN).
        """
        usage = utils.CmdCpuUsage()
        other_finished = Event()
        # The command waits for this file, which is created only once the other child has been reaped, so the
        # other child always finishes while the command runs.
        flag = tmp_path / "other_finished"

        def run_other_child() -> None:
            try:
                subprocess.run(_burn_cmd(), shell=True, check=True, capture_output=True)
                other_finished.set()
            finally:
                flag.touch()

        other = Thread(target=run_other_child, daemon=True)
        other.start()
        utils.run_cmd(
            f"while [ ! -e {shlex.quote(str(flag))} ]; do sleep 0.05; done",
            timeout=THREAD_JOIN_TIMEOUT_S,
            cpu_usage=usage,
        )
        other.join(THREAD_JOIN_TIMEOUT_S)

        assert other_finished.is_set(), "The other child failed"
        assert _total_cpu_s(usage) < BURN_CPU_S / 3

    @posix_only
    @pytest.mark.unittest
    @pytest.mark.parametrize(("exit_cmd", "return_code"), [("exit 3", 3), ("kill -KILL $$", -9)])
    def test_reports_a_failing_command(self, exit_cmd: str, return_code: int) -> None:
        """A command that exits non-zero, or is killed by a signal, fails with the return code Popen would
        give, and its usage is still reported.
        """
        usage = utils.CmdCpuUsage()

        with pytest.raises(RuntimeError, match=f"Return code: {return_code},"):
            utils.run_cmd(f"{_burn_cmd()}; {exit_cmd}", cpu_usage=usage)
        assert _total_cpu_s(usage) >= BURN_CPU_S * BURN_TOLERANCE

        usage = utils.CmdCpuUsage()
        assert utils.run_cmd(f"{_burn_cmd()}; {exit_cmd}", ignore_errors=True, cpu_usage=usage) == ""
        assert _total_cpu_s(usage) >= BURN_CPU_S * BURN_TOLERANCE

    @posix_only
    @pytest.mark.unittest
    @pytest.mark.parametrize("ignore_errors", [False, True])
    def test_timed_out_command_is_killed_and_reaped(
        self, monkeypatch: pytest.MonkeyPatch, ignore_errors: bool
    ) -> None:
        """A timed-out command is reaped and keeps its stderr, with partial CPU usage omitted."""
        started: list[subprocess.Popen[bytes]] = []

        class RecordingReaper(utils._CommandReaper):
            def __init__(self, p: subprocess.Popen[bytes]) -> None:
                super().__init__(p)
                started.append(p)

        monkeypatch.setattr(utils, "_CommandReaper", RecordingReaper)
        usage = utils.CmdCpuUsage(user_cpu_s=1.0, system_cpu_s=2.0)
        cmd = "echo started >&2; sleep 30"

        start = time.monotonic()
        if ignore_errors:
            assert utils.run_cmd(cmd, ignore_errors=True, timeout=0.5, cpu_usage=usage) == ""
        else:
            with pytest.raises(utils.CommandTimeoutError) as excinfo:
                utils.run_cmd(cmd, timeout=0.5, cpu_usage=usage)
            assert str(excinfo.value).endswith(f"was killed: {cmd}; last stderr: started")
        elapsed = time.monotonic() - start

        assert elapsed < 5.0, f"run_cmd took {elapsed:.1f}s to give up on a 0.5s timeout"
        assert [p.returncode for p in started] == [-9], "The killed shell was not reaped"
        assert usage == utils.CmdCpuUsage()

    @pytest.mark.unittest
    def test_stub_reports_no_usage(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """In test mode the command is stubbed out, so there is no usage, even in a reused CmdCpuUsage."""
        monkeypatch.setattr(root_cfg, "ST_MODE", root_cfg.SOFTWARE_TEST_MODE.TESTING)
        usage = utils.CmdCpuUsage(user_cpu_s=1.0, system_cpu_s=2.0)

        utils.run_cmd("echo hello", ignore_errors=True, cpu_usage=usage)

        assert usage == utils.CmdCpuUsage()


# Long enough that a healthy check thread always finishes; short enough that a deadlock fails fast.
THREAD_JOIN_TIMEOUT_S = 10.0


class _MountHarness:
    """Stands in for the expidite mount and the module logger while exercising the load checks."""

    def __init__(self) -> None:
        self.percent = 0.0
        self.reads = 0
        # Widens the window in which racing threads can both pass the staleness gate.
        self.delay = 0.0
        self.logger = MagicMock()

    def disk_usage(self, _path: str) -> SimpleNamespace:
        self.reads += 1
        time.sleep(self.delay)
        return SimpleNamespace(percent=self.percent)

    def warnings(self) -> list[str]:
        return [str(call.args[0]) for call in self.logger.warning.call_args_list]

    def low_disk_warnings(self) -> list[str]:
        return [w for w in self.warnings() if "Failing to keep up" in w]


@pytest.fixture
def mount(monkeypatch: pytest.MonkeyPatch) -> _MountHarness:
    """Present as an RPi with a settable mount usage, and reset the module-level check caches.

    monkeypatch restores the cached globals afterwards, so the checks cannot leak state between tests.
    """
    harness = _MountHarness()
    monkeypatch.setattr(root_cfg, "running_on_rpi", True)
    monkeypatch.setattr(utils, "logger", harness.logger)
    monkeypatch.setattr(utils, "last_space_check", dt.datetime(1970, 1, 1, tzinfo=UTC))
    monkeypatch.setattr(utils, "last_space_check_value", 0.0)
    monkeypatch.setattr(utils, "last_space_check_outcome", False)
    monkeypatch.setattr(utils, "last_space_check_breakdown", "")
    monkeypatch.setattr(utils, "_summarise_mount_usage", lambda: "processing 9MB in 9 files")
    monkeypatch.setattr(utils, "last_temp_check", dt.datetime(1970, 1, 1, tzinfo=UTC))
    monkeypatch.setattr(utils, "last_temp_check_outcome", False)
    monkeypatch.setattr(utils.psutil, "disk_usage", harness.disk_usage)
    # sensors_temperatures is Linux-only, so it is absent on the dev machines running these tests.
    monkeypatch.setattr(utils.psutil, "sensors_temperatures", dict, raising=False)
    return harness


class Test_load_checks:
    @pytest.mark.unittest
    def test_failing_to_keep_up_warns_above_critical(self, mount: _MountHarness) -> None:
        """Critical mount usage stalls the sensors, and says so."""
        mount.percent = 80.0

        assert utils.failing_to_keep_up() is True
        assert len(mount.low_disk_warnings()) == 1
        assert "80.0%" in mount.low_disk_warnings()[0]

    @pytest.mark.unittest
    def test_failing_to_keep_up_quiet_below_critical(self, mount: _MountHarness) -> None:
        """Usage under the critical threshold is not a stall and must not raise the warning."""
        mount.percent = 50.0

        assert utils.failing_to_keep_up() is False
        assert mount.low_disk_warnings() == []

    @pytest.mark.unittest
    def test_low_disk_warning_survives_a_reduce_load_refresh(self, mount: _MountHarness) -> None:
        """Regression: the stall must be reported whichever check refreshes the shared reading first.

        Both checks share one cached reading and one clock. When reduce_load_advised() refreshed it first
        - the natural order in a sensor loop - it used to reset that clock silently, so failing_to_keep_up()
        returned a cached True and stalled every sensor thread without ever logging why.
        """
        mount.percent = 80.0

        assert utils.reduce_load_advised() is True
        assert utils.failing_to_keep_up() is True
        assert len(mount.low_disk_warnings()) == 1, "The stall was not reported"

    @pytest.mark.unittest
    def test_checks_share_one_disk_reading(self, mount: _MountHarness) -> None:
        """The point of the shared cache: one disk read serves both checks for the whole interval."""
        mount.percent = 10.0

        utils.reduce_load_advised()
        utils.failing_to_keep_up()
        utils.failing_to_keep_up()

        assert mount.reads == 1

    @pytest.mark.unittest
    def test_checks_are_inert_off_rpi(self, mount: _MountHarness, monkeypatch: pytest.MonkeyPatch) -> None:
        """Off an RPi there is no expidite mount to measure, so neither check reads the disk."""
        monkeypatch.setattr(root_cfg, "running_on_rpi", False)
        mount.percent = 99.0

        assert utils.failing_to_keep_up() is False
        assert utils.reduce_load_advised() is False
        assert mount.reads == 0

    @pytest.mark.unittest
    def test_concurrent_checks_refresh_the_reading_once(self, mount: _MountHarness) -> None:
        """Regression: sensor threads race here, so the cached state must be updated under a lock.

        Without one, every thread arriving while the reading is stale passes the staleness gate before any
        of them has published a timestamp, so they all read the mount and a caller can be handed the
        previous outcome marked fresh for the rest of the interval.
        """
        mount.percent = 80.0
        mount.delay = 0.05
        outcomes: list[bool | None] = [None] * 8

        def check(index: int) -> None:
            outcomes[index] = utils.failing_to_keep_up()

        threads = [Thread(target=check, args=(i,), daemon=True) for i in range(len(outcomes))]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + THREAD_JOIN_TIMEOUT_S
        for thread in threads:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))

        assert not any(thread.is_alive() for thread in threads), "A check thread never completed"
        assert mount.reads == 1, f"The mount was read {mount.reads} times in one interval"
        assert outcomes == [True] * len(outcomes)

    @pytest.mark.unittest
    def test_mixed_concurrent_checks_do_not_deadlock(self, mount: _MountHarness) -> None:
        """Both checks take the shared lock, and reduce_load_advised() drives the other one.

        A lock-ordering mistake here deadlocks rather than failing an assertion, so the threads are joined
        with a timeout and checked for liveness.
        """
        mount.percent = 80.0
        mount.delay = 0.02
        checks: list[Callable[[], bool]] = [utils.failing_to_keep_up, utils.reduce_load_advised]
        completed: list[bool] = [False] * 8

        def check(index: int) -> None:
            checks[index % len(checks)]()
            completed[index] = True

        threads = [Thread(target=check, args=(i,), daemon=True) for i in range(len(completed))]
        for thread in threads:
            thread.start()
        deadline = time.monotonic() + THREAD_JOIN_TIMEOUT_S
        for thread in threads:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))

        assert all(completed), "A check thread deadlocked on the shared lock"
        assert mount.reads == 1

    @pytest.mark.unittest
    def test_mount_walk_does_not_block_other_threads(
        self, mount: _MountHarness, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The walk stats every file on the mount, so it must not be held across _check_lock.

        It is slowest exactly when the mount is fullest, which is when the most sensor threads are calling
        continue_recording(). Held under the lock it would serialise all of them behind one walk.
        """
        walking = Event()
        release = Event()

        def slow_walk() -> str:
            walking.set()
            release.wait(THREAD_JOIN_TIMEOUT_S)
            return "processing 9MB in 9 files"

        monkeypatch.setattr(utils, "_summarise_mount_usage", slow_walk)
        mount.percent = 80.0

        walker = Thread(target=utils.failing_to_keep_up, daemon=True)
        walker.start()
        assert walking.wait(THREAD_JOIN_TIMEOUT_S), "The walk never started"

        # The walk is in flight; a second thread must be handed the cached reading, not made to wait.
        start = time.monotonic()
        assert utils.failing_to_keep_up() is True
        elapsed = time.monotonic() - start

        release.set()
        walker.join(THREAD_JOIN_TIMEOUT_S)
        assert not walker.is_alive(), "The walking thread never completed"
        assert elapsed < 1.0, f"failing_to_keep_up() blocked for {elapsed:.1f}s behind the mount walk"

    @pytest.mark.unittest
    def test_mount_breakdown_names_every_entry(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Every top-level directory is named, biggest first, including the empty ones.

        A stage sitting at 0 files is what rules that stage out as the cause of the backlog.
        """
        for name, files, size in [("processing", 2, 400000), ("upload", 0, 0), ("logs", 1, 3000)]:
            (tmp_path / name / "nested").mkdir(parents=True)
            for i in range(files):
                (tmp_path / name / "nested" / f"f{i}.dat").write_bytes(b"x" * size)
        monkeypatch.setattr(root_cfg, "ROOT_WORKING_DIR", tmp_path)

        breakdown = utils._summarise_mount_usage()

        assert breakdown == "processing 0.8MB in 2 files, logs 0.0MB in 1 file, upload 0.0MB in 0 files"

    @pytest.mark.unittest
    def test_mount_breakdown_survives_an_unreadable_mount(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The breakdown is diagnostic text, so a failure to read the mount must not lose the warning."""
        monkeypatch.setattr(root_cfg, "ROOT_WORKING_DIR", Path("no-such-mount"))

        assert "breakdown unavailable" in utils._summarise_mount_usage()

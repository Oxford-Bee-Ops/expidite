"""Execute environment dependent setup."""

import contextlib
import datetime as dt
import os
import re
import selectors
import signal
import subprocess
import time
from dataclasses import dataclass
from datetime import UTC
from pathlib import Path
from threading import Lock, Timer

import psutil

from expidite_rpi.core import api
from expidite_rpi.core import configuration as root_cfg

logger = root_cfg.setup_logger("expidite")

##############################################################################################################
# Functions used by sensors.
##############################################################################################################

last_space_check = dt.datetime(1970, 1, 1, tzinfo=UTC)
last_space_check_value = 0.0
last_space_check_outcome = False
last_space_check_breakdown = ""
last_temp_check = dt.datetime(1970, 1, 1, tzinfo=UTC)
last_temp_check_outcome = False
_check_lock = Lock()  # Guards the cached readings above, their outcomes and their clocks.
CRITICAL_EXPIDITE_MOUNT_THRESHOLD = 75.0
HIGH_EXPIDITE_MOUNT_THRESHOLD = 25.0
# Raspberry Pi throttles the CPU beginning at 80℃ (soft throttling) and more aggressively at 85℃ (hard
# throttling), so we reduce load before that point.
HIGH_TEMPERATURE_THRESHOLD = 75.0
# How long a reading is reused for, covering both the mount-usage and the CPU-temperature caches below.
CHECK_INTERVAL_S = 30.0


def _summarise_mount_usage() -> str:
    """Return a one-line breakdown of what is occupying ROOT_WORKING_DIR, biggest directory first.

    Each pipeline stage owns a top-level directory (processing, staging, upload, tmp and logs), so naming
    them says whether the mount is backed up behind a DataProcessor, behind the cloud, or is just log churn.

    Best-effort: files are created and deleted under us while we walk, so anything that vanishes mid-walk
    is skipped rather than raising into the caller's warning path.
    """
    entries: list[tuple[int, int, str]] = []
    try:
        children = list(root_cfg.ROOT_WORKING_DIR.iterdir())
    except OSError as e:
        return f"breakdown unavailable ({e})"

    for child in children:
        size = 0
        count = 0
        with contextlib.suppress(OSError):
            if child.is_dir():
                for path in child.rglob("*"):
                    with contextlib.suppress(OSError):
                        if path.is_file():
                            size += path.stat().st_size
                            count += 1
            elif child.is_file():
                size = child.stat().st_size
                count = 1
        entries.append((size, count, child.name))

    if not entries:
        return "mount is empty"

    entries.sort(reverse=True)
    return ", ".join(
        f"{name} {size / 1000000:.1f}MB in {count} file{'' if count == 1 else 's'}"
        for size, count, name in entries
    )


def _refresh_space_check() -> bool:
    """Refresh the cached mount usage if it is stale, and return whether usage is critical.

    The low-disk warning belongs here, with the refresh, rather than in failing_to_keep_up(). Both public
    checks share one cached reading and one clock, so whichever of them refreshes first resets that clock
    for the other. With the warning in failing_to_keep_up() alone, a reduce_load_advised() call winning
    the window would refresh silently and leave failing_to_keep_up() stalling every sensor thread on a
    cached True that was never reported - the stall was invisible in the fleet logs.
    """
    global last_space_check, last_space_check_value, last_space_check_outcome
    global last_space_check_breakdown

    with _check_lock:
        now = api.utc_now()
        if (now - last_space_check).total_seconds() < CHECK_INTERVAL_S:
            return last_space_check_outcome

        last_space_check_value = psutil.disk_usage(str(root_cfg.ROOT_WORKING_DIR)).percent
        last_space_check_outcome = last_space_check_value > CRITICAL_EXPIDITE_MOUNT_THRESHOLD
        last_space_check = now
        usage = last_space_check_value
        is_critical = last_space_check_outcome

    breakdown = _summarise_mount_usage() if usage > HIGH_EXPIDITE_MOUNT_THRESHOLD else ""
    with _check_lock:
        last_space_check_breakdown = breakdown

    if is_critical:
        logger.warning(
            f"{root_cfg.RAISE_WARN()}Failing to keep up due to low disk space: expidite mount usage "
            f"{usage}% (threshold {CRITICAL_EXPIDITE_MOUNT_THRESHOLD}%); largest contents: {breakdown}"
        )

    return is_critical


def failing_to_keep_up() -> bool:
    """Function that allows us to back off intensive operations if we're running low on space."""
    if not root_cfg.running_on_rpi:
        return False

    return _refresh_space_check()


def reduce_load_advised() -> bool:
    """Function that allows us to back off intensive operations if we're running under high load."""
    global last_temp_check, last_temp_check_outcome

    if not root_cfg.running_on_rpi:
        return False

    _refresh_space_check()

    with _check_lock:
        now = api.utc_now()
        if (now - last_temp_check).total_seconds() < CHECK_INTERVAL_S:
            return last_temp_check_outcome

        cpu_readings = psutil.sensors_temperatures().get("cpu_thermal")
        cpu_temp = cpu_readings[0].current if cpu_readings else 0

        cpu_too_hot = cpu_temp > HIGH_TEMPERATURE_THRESHOLD
        mount_too_full = last_space_check_value > HIGH_EXPIDITE_MOUNT_THRESHOLD

        if cpu_too_hot:
            logger.warning(
                f"{root_cfg.RAISE_WARN()}Advising to reduce load due to high CPU temperature "
                f"{cpu_temp}℃ (threshold {HIGH_TEMPERATURE_THRESHOLD}℃)"
            )
        if mount_too_full:
            logger.warning(
                f"{root_cfg.RAISE_WARN()}Advising to reduce load due to high expidite mount usage "
                f"{last_space_check_value}% (threshold {HIGH_EXPIDITE_MOUNT_THRESHOLD}%); "
                f"largest contents: {last_space_check_breakdown or 'not yet sampled'}"
            )

        last_temp_check_outcome = cpu_too_hot or mount_too_full
        last_temp_check = now

        return last_temp_check_outcome


##############################################################################################################
# Run a system command and return the output, or throw an exception on bad return code
##############################################################################################################
# Lines of a timed-out command's stderr kept in its error message: enough to show why it hung (e.g. rpicam's
# "Device timeout detected" when the camera sends no frames) without flooding the warning.
TIMEOUT_STDERR_TAIL_LINES: int = 10


class CommandTimeoutError(RuntimeError):
    """Raised by run_cmd when a command does not finish within its timeout and is killed."""


def _stderr_tail(err: bytes | None) -> str:
    """Return the last TIMEOUT_STDERR_TAIL_LINES non-blank lines of err, formatted to end an error message."""
    text = (err or b"").decode("utf-8", errors="replace")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if not lines:
        return ""
    return "; last stderr: " + " | ".join(lines[-TIMEOUT_STDERR_TAIL_LINES:])


@dataclass
class CmdCpuUsage:
    """The CPU time used by a command, filled in by run_cmd or run_video_cmd when passed as cpu_usage.

    The times cover the shell that ran the command and every process the shell waited for: the command itself
    and any children it waited for, but no other child of this Python process. Both are None on Windows, in
    test mode, and when the command could not be reaped (it is still running after a timeout). A timed-out
    command's process group is killed, so the shell dies without waiting for its children and their time is
    lost; only the shell's own time (which is the command's, if the shell ran it in place) is counted.
    """

    user_cpu_s: float | None = None
    system_cpu_s: float | None = None


# Bytes read at a time from a command's stdout or stderr, as Popen.communicate() reads.
_PIPE_READ_SIZE = 32768
# Longest sleep between checks while waiting, with a timeout, for a command to exit, as Popen.wait() uses.
_REAP_POLL_MAX_S = 0.05


class _CommandReaper:
    """Popen.communicate() for POSIX that reaps the process with os.wait4, which returns its CPU usage.

    communicate() reaps the process with waitpid, after which the kernel's record of its CPU usage is gone.
    This reads stdout and stderr itself, then reaps with wait4 and sets p.returncode as communicate() would.
    Like communicate() it can be called again after a timeout: output read so far is kept, and each
    TimeoutExpired carries all the stderr read so far.
    """

    def __init__(self, p: "subprocess.Popen[bytes]", cpu_usage: CmdCpuUsage | None) -> None:
        self._p = p
        self._cpu_usage = cpu_usage
        self._out = bytearray()
        self._err = bytearray()
        self._selector = selectors.DefaultSelector()
        self._pipes_open = 0
        for pipe, buffer in ((p.stdout, self._out), (p.stderr, self._err)):
            assert pipe is not None
            self._selector.register(pipe, selectors.EVENT_READ, (pipe, buffer))
            self._pipes_open += 1

    def communicate(self, timeout: float | None = None) -> tuple[bytes, bytes]:
        """Read stdout and stderr to their end, then reap the process; raise TimeoutExpired after timeout."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while self._pipes_open:
            remaining = None if deadline is None else self._remaining(deadline, timeout)
            for key, _ in self._selector.select(remaining):
                pipe, buffer = key.data
                chunk = os.read(key.fd, _PIPE_READ_SIZE)
                if chunk:
                    buffer.extend(chunk)
                else:
                    self._selector.unregister(pipe)
                    pipe.close()
                    self._pipes_open -= 1
        self._selector.close()
        if self._p.returncode is None:
            self._reap(deadline, timeout)
        return bytes(self._out), bytes(self._err)

    def close(self) -> None:
        """Release the pipes and the selector of a process that is being given up on."""
        self._selector.close()
        for pipe in (self._p.stdout, self._p.stderr):
            if pipe is not None:
                pipe.close()

    def _remaining(self, deadline: float, timeout: float | None) -> float:
        """Return the seconds left before deadline, or raise TimeoutExpired if there are none."""
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(
                self._p.args, timeout or 0, output=bytes(self._out), stderr=bytes(self._err)
            )
        return remaining

    def _reap(self, deadline: float | None, timeout: float | None) -> None:
        """Wait for the process to exit and reap it, recording its exit code and CPU usage."""
        pid = self._p.pid
        try:
            if deadline is None:
                _, status, usage = os.wait4(pid, 0)
            else:
                # wait4 cannot time out, so poll it, sleeping a little longer each time as Popen.wait() does.
                delay = 0.0005
                while True:
                    reaped, status, usage = os.wait4(pid, os.WNOHANG)
                    if reaped:
                        break
                    delay = min(delay * 2, self._remaining(deadline, timeout), _REAP_POLL_MAX_S)
                    time.sleep(delay)
        except ChildProcessError:
            # Something else reaped it (e.g. SIGCHLD is ignored), taking its exit status and usage. Popen
            # treats this as success too.
            self._p.returncode = 0
            return
        self._p.returncode = os.waitstatus_to_exitcode(status)
        if self._cpu_usage is not None:
            self._cpu_usage.user_cpu_s = usage.ru_utime
            self._cpu_usage.system_cpu_s = usage.ru_stime


def run_cmd(
    cmd: str,
    ignore_errors: bool = False,
    grep_strs: list[str] | None = None,
    timeout: float | None = None,
    *,
    cpu_usage: CmdCpuUsage | None = None,
) -> str:
    """Run a system command and return the output, or throw an exception on bad return code.

    Parameters:
        cmd: str
            The command to run. This should be a string that can be passed to the shell.
        ignore_errors: bool
            If True, ignore errors and return an empty string. If False, raise an exception on error.
        grep_strs: list[str]
            A list of strings to grep for in the output. If None, return the full output.
            If not None, return only the lines that contain all of the strings in the list.
        timeout: float | None
            Maximum number of seconds to wait for the command to complete. If None (the default), wait
            indefinitely. If the command does not complete within the timeout, the whole process group is
            killed (so shell-spawned children such as rpicam-vid are terminated, not orphaned) and the
            command is treated as a failure: return "" if ignore_errors, otherwise raise CommandTimeoutError,
            whose message ends with the last lines the command wrote to stderr.
        cpu_usage: CmdCpuUsage | None
            If given, run_cmd sets its fields to the CPU time the command used, on every outcome: success,
            failure or timeout. It sets them to None first, so a reused CmdCpuUsage never keeps an earlier
            command's times. See CmdCpuUsage for what is counted and when the times stay None.

    Returns:
        str
            The output of the command. If ignore_errors is True, return an empty string on error.
            If grep_strs is not None, return only the lines that contain all of the strings in the list.

    Raises:
        Exception
            If the command fails and ignore_errors is False, raise an exception with the error message.

    """
    if cpu_usage is not None:
        cpu_usage.user_cpu_s = None
        cpu_usage.system_cpu_s = None

    # In test mode, we stub out commands so that we can run more realistic test scenarios.
    if root_cfg.ST_MODE == root_cfg.SOFTWARE_TEST_MODE.TESTING:
        from expidite_rpi.utils.rpi_emulator import RpiEmulator

        harness = RpiEmulator.get_instance()
        return harness.run_cmd_test_stub(cmd, ignore_errors, grep_strs)

    if root_cfg.running_on_windows:
        assert ignore_errors, "run_cmd is not fully supported on Windows"

    try:
        # start_new_session puts the shell and any children it spawns into a new process group, so that on
        # timeout we can kill the whole group rather than leaving children (e.g. rpicam-vid) running.
        p = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            shell=True,
            start_new_session=not root_cfg.running_on_windows,
        )
        # Off Windows, read the output and reap the process ourselves, with os.wait4, to learn its CPU usage.
        reaper = None if root_cfg.running_on_windows else _CommandReaper(p, cpu_usage)
        communicate = p.communicate if reaper is None else reaper.communicate
        try:
            out, err = communicate(timeout=timeout)
        except subprocess.TimeoutExpired as timed_out:
            _kill_process_group(p)
            # communicate() again to reap the killed process and drain its pipes. SIGKILL closes the
            # children's pipe ends so this normally returns at once, but bound it anyway: a process wedged
            # in the kernel (e.g. a camera driver in uninterruptible sleep, which only acts on SIGKILL once
            # the syscall returns) would otherwise keep the pipe open and re-hang us here. If the reap also
            # times out we give up on it and free this thread; the leaked child needs a restart/reboot.
            # Each TimeoutExpired carries the stderr read so far, and communicate() keeps it between calls, so
            # the reap's stderr (returned or carried by its own timeout) normally holds everything; the first
            # timeout's stderr is the fallback.
            err = timed_out.stderr or b""
            try:
                _, err = communicate(timeout=10)
            except subprocess.TimeoutExpired as reap_timed_out:
                err = max(err, reap_timed_out.stderr or b"", key=len)
                if reaper is not None:
                    reaper.close()
            msg = (
                f"{root_cfg.RAISE_WARN()}Command timed out after {timeout}s and was killed: {cmd}"
                f"{_stderr_tail(err)}"
            )
            if ignore_errors:
                logger.warning(msg)
                return ""
            raise CommandTimeoutError(msg) from None

        if p.returncode != 0:
            if ignore_errors:
                logger.info(
                    f"Ignoring failure running command: {cmd} Return code: {p.returncode} Err output: {err!s}"
                )
                return ""
            msg = (
                f"{root_cfg.RAISE_WARN()}Error running command: {cmd}, "
                f"Return code: {p.returncode}, Error: {err!s}"
            )
            raise RuntimeError(msg)

        # Return lines that contain all of the entries in grep_strs
        output = out.decode("utf-8").strip()
        if grep_strs is not None:
            for grep_str in grep_strs:
                output = "\n".join([x for x in output.split("\n") if grep_str in x])

        return output

    except FileNotFoundError:
        logger.exception(f"{root_cfg.RAISE_WARN()}Command not found: {cmd}")
        if ignore_errors:
            return ""
        raise


def _kill_process_group(p: "subprocess.Popen[bytes]") -> None:
    """Kill the process group led by p so that shell-spawned children are terminated too.

    On POSIX the process was started with start_new_session=True, giving it its own process group whose id
    equals the shell's pid; SIGKILL to that group takes down the shell and any children (e.g. rpicam-vid).
    On Windows (only reached in ignore_errors mode) we fall back to killing the process directly.
    """
    if root_cfg.running_on_windows:
        with contextlib.suppress(Exception):
            p.kill()
        return
    # os.killpg / os.getpgid / signal.SIGKILL are POSIX-only; this branch only runs on Linux.
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(os.getpgid(p.pid), signal.SIGKILL)


# Default duration (seconds) assumed for a video/still command that does not specify a "-t" timeout.
VIDEO_CMD_DEFAULT_DURATION_S: float = 180.0
# Extra grace (seconds) added on top of the command's own duration before we treat it as hung. This is a
# safety backstop to turn an infinite hang into a normal exception, not a tuning knob, so keep it generous.
VIDEO_CMD_TIMEOUT_MARGIN_S: float = 180.0


def run_video_cmd(
    cmd: str,
    ignore_errors: bool = False,
    grep_strs: list[str] | None = None,
    default_duration_s: float = VIDEO_CMD_DEFAULT_DURATION_S,
    margin_s: float = VIDEO_CMD_TIMEOUT_MARGIN_S,
    *,
    cpu_usage: CmdCpuUsage | None = None,
) -> str:
    """Run an rpicam-style camera command with a timeout derived from its own "-t" duration.

    rpicam-vid / rpicam-still occasionally hang at the libcamera/hardware level and ignore their own "-t"
    timer, leaving the calling sensor thread blocked forever inside run_cmd. This wrapper parses the
    command's "-t <milliseconds>" duration (falling back to default_duration_s when absent, and passes run_cmd
    a timeout of duration + margin, so a hung camera becomes a bounded, recoverable exception rather than
    permanently stuck.

    Returns the command's stdout (e.g. rpicam-still "--metadata -" JSON), not a return code: a non-zero exit
    raises unless ignore_errors is set. Pass cpu_usage to learn the CPU time the command used, which for
    rpicam-vid on a Pi 5 includes its software H.264 encoding: see run_cmd.
    """
    match = re.search(r"\s-t\s+(\d+)", cmd)
    duration_s = int(match.group(1)) / 1000 if match else default_duration_s
    return run_cmd(
        cmd,
        ignore_errors=ignore_errors,
        grep_strs=grep_strs,
        timeout=duration_s + margin_s,
        cpu_usage=cpu_usage,
    )


##############################################################################################################
# Timer class that repeats
##############################################################################################################
class RepeatTimer(Timer):
    def run(self) -> None:
        while not self.finished.wait(self.interval):
            self.function(*self.args, **self.kwargs)


def get_current_user() -> str:
    """Get the current user name."""
    if root_cfg.running_on_windows:
        try:
            return os.getlogin()
        except Exception as e:
            return f"Error retrieving user: {e}"
    else:
        try:
            import pwd

            return pwd.getpwuid(os.getuid()).pw_name
        except Exception as e:
            return f"Error retrieving user: {e}"


##############################################################################################################
# Utility to determine if a process is already running
#
# Looks for process_name in the list of running processes and confirms that the process ID is not the current
# process ID.
##############################################################################################################
def is_already_running(process_name: str) -> bool:
    if root_cfg.running_on_windows:
        logger.warning("is_already_running not supported on Windows")
        return False

    for proc in psutil.process_iter():
        try:
            # Check if process name contains the given name string.
            if process_name in str(proc.cmdline()):
                # Check that the process ID is not our process ID
                if proc.pid != os.getpid():
                    print("Process already running:" + str(proc.cmdline()) + " PID:" + str(proc.pid))
                    return True

        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            pass
    return False


##############################################################################################################
# Utility to check what processes are running.
#
# All the interesting ones are python ones and we can match a module string eg core.device_manager
#
# This function discards all lines and all parts of the line that don't match the module string
# It builds up a set of the module strings, discarding duplicates
##############################################################################################################
def check_running_processes(search_string: str = "core") -> set[str]:
    if root_cfg.running_on_windows:
        logger.warning("check_running_processes not supported on Windows")
        return set()

    processes: set[str] = set()
    for proc in psutil.process_iter():
        try:
            for line in proc.cmdline():
                # Parse the line into the space-separated segments
                segments = line.split(" ")
                # Find the segment that contains the search string
                for segment in segments:
                    if search_string in segment:
                        processes.add(segment)
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
            pass
    return processes


##############################################################################################################
# Convert a file from H264 to MP4 format
##############################################################################################################
def convert_h264_to_mp4(src_file: Path, dst_file: Path) -> None:
    # Use ffmpeg to convert H264 to MP4 while maintaining image quality
    command = [
        "ffmpeg",
        "-y",  # Overwrite the output file if it exists
        "-i",
        str(src_file),
        "-c:v",
        "libx264",
        "-pix_fmt",
        "yuv420p",
        "-preset",
        "superfast",
        "-crf",
        "18",
        str(dst_file),
    ]
    subprocess.run(command, check=True)

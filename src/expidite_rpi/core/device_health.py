import os
import re
import socket
import subprocess
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from time import sleep
from typing import Any

import psutil

from expidite_rpi.core import api, reboot
from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.core.cloud_connector import CloudConnector
from expidite_rpi.core.device_manager import DeviceManager
from expidite_rpi.core.dp_config_objects import SensorCfg, Stream
from expidite_rpi.core.sensor import Sensor
from expidite_rpi.utils import utils

if root_cfg.running_on_rpi:
    from systemd import journal  # type: ignore

    def get_logs(
        since: datetime | None = None,
        min_priority: int | None = None,
        grep_str: list[str] | None = None,
        max_logs: int = 1000,
    ) -> list[dict[str, Any]]:
        """Fetch logs from the system journal.

        Args:
            since (datetime): A timestamp to fetch logs since.
            min_priority (int): The priority level (e.g., 6 for informational, 4 for warnings).
            grep_str (list[str]): List of strings to filter log messages.
            max_logs (int): Maximum number of logs to fetch.

        Returns:
            list[dict[str, Any]]: A list of log entries.
        """
        logs: list[dict[str, Any]] = []
        try:
            reader = journal.Reader()
        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}Failed to initialize journal reader")
            return logs

        try:
            # Set filters.
            if since:
                reader.seek_realtime(since.timestamp())

            # Iterate through the logs.
            for entry in reader:
                priority = int(entry.get("PRIORITY", 9))
                message = entry.get("MESSAGE", "")
                if (min_priority is None or priority <= min_priority or api.RAISE_WARN_TAG in message) and (
                    grep_str is None or all(s in message for s in grep_str)
                ):
                    time_logged: datetime = entry.get("__REALTIME_TIMESTAMP")
                    log_entry = {
                        "time_logged": time_logged,
                        "message": entry.get("MESSAGE", "No message"),
                        "process_id": entry.get("_PID"),
                        "process_name": entry.get("_COMM"),
                        "executable_path": entry.get("_EXE"),
                        "priority": entry.get("PRIORITY"),
                    }
                    logs.append(log_entry)
                    if len(logs) >= max_logs:
                        break
        finally:
            reader.close()
        logger.info(f"Fetched {len(logs)} logs from the journal.")

        return logs
else:

    def get_logs(
        since: datetime | None = None,
        min_priority: int | None = None,
        grep_str: list[str] | None = None,
        max_logs: int = 1000,
    ) -> list[dict[str, Any]]:
        return []


logger = root_cfg.setup_logger("expidite")

# HEART - special datastream for recording device & system health
HEART_FIELDS = [
    "boot_time",
    "last_update_time",
    "cpu_percent",
    "total_memory_gb",
    "memory_percent",
    "memory_free",
    "disk_percent",
    "disk_bytes_written_in_period",
    "io_bytes_sent",
    "expidite_mount_size",
    "expidite_mount_percent",
    "cpu_temperature",
    "fan_rpm",
    "ssid",
    "signal_strength",
    "packet_loss",
    "current_ping_fail_run",
    "ip_address",
    "power_status",
    "pmic_power_w",
    "input_voltage",
    "process_list",
    "expidite_version",
    "user_code_version",
    "python_version",
]

# WARNING - special datastream for capturing warning and error logs from any component
WARNING_FIELDS = [
    "time_logged",
    "message",
    "process_id",
    "process_name",
    "executable_path",
    "priority",
]

HEART_STREAM_INDEX = 0
WARNING_STREAM_INDEX = 1

# The Pi 5 firmware creates this node only when it detects a fan at boot. Its hwmon files are world-readable:
# pwm1 is the drive level (0-255) and fan1_input the measured speed in rpm.
COOLING_FAN_SYSFS_DIR = Path("/sys/devices/platform/cooling_fan")

# fan_rpm HEART values other than a measured speed. The Pi 5 switches the fan off (pwm1 == 0) below about
# 50C, so FAN_OFF is normal on a cool device.
FAN_NOT_SPINNING = "0"
FAN_OFF = "off"
FAN_NOT_DETECTED = "none"

# Warning text for the fan_rpm values that indicate a fault on a device with fan_expected set.
FAN_FAULT_MESSAGES = {
    FAN_NOT_SPINNING: "Fan detected and driven but not spinning (0 rpm)",
    FAN_NOT_DETECTED: "No fan detected at boot",
}


def read_fan_rpm(cooling_fan_dir: Path, recheck_seconds: float) -> str:
    """Read the cooling fan state from sysfs as a fan_rpm HEART value.

    Returns the measured rpm when the fan is driven and spinning, FAN_NOT_SPINNING when it is driven but
    reads 0 rpm on two reads recheck_seconds apart, FAN_OFF when the fan is detected but not driven, and
    FAN_NOT_DETECTED when there is no cooling fan hwmon directory. Returns "" if the files cannot be read.
    """
    hwmon_dirs = sorted((cooling_fan_dir / "hwmon").glob("hwmon*"))
    if not hwmon_dirs:
        return FAN_NOT_DETECTED
    hwmon_dir = hwmon_dirs[0]

    def read_pwm_and_rpm() -> tuple[int, int]:
        pwm = int((hwmon_dir / "pwm1").read_text().strip())
        rpm = int((hwmon_dir / "fan1_input").read_text().strip())
        return pwm, rpm

    try:
        pwm, rpm = read_pwm_and_rpm()
        if pwm > 0 and rpm == 0:
            # A fan that has only just been switched on can briefly read 0, so re-read before reporting it.
            sleep(recheck_seconds)
            pwm, rpm = read_pwm_and_rpm()
    except (OSError, ValueError) as e:
        logger.warning(f"Failed to read fan state from {hwmon_dir}: {e}")
        return ""

    if pwm == 0:
        return FAN_OFF
    return str(rpm)


# Pi 5 PMIC telemetry: `vcgencmd pmic_read_adc` prints a current (<rail>_A) and a voltage (<rail>_V) line
# for each power rail, e.g. "VDD_CORE_A current(7)=2.66340000A" and "VDD_CORE_V volt(15)=0.82000000V", plus
# the USB-C input voltage as "EXT5V_V volt(24)=5.12416000V" (which has no matching current).
PMIC_ADC_LINE = re.compile(r"^\s*(?P<rail>\S+)_(?P<kind>[AV])\s+\w+\(\d+\)=(?P<value>[-+\d.eE]+)[AV]\s*$")
PMIC_INPUT_RAIL = "EXT5V"


def parse_pmic_read_adc(output: str) -> tuple[str, str]:
    """Parse `vcgencmd pmic_read_adc` output into (pmic_power_w, input_voltage) HEART values.

    pmic_power_w is the sum of current x voltage over every rail that reports both, in watts to 2 dp. It
    reads lower than the board's true input power, because it leaves out conversion losses and some USB and
    peripheral draw, so treat it as a trend and calibrate it against a USB-C power meter before using it as an
    absolute figure. input_voltage is the USB-C input voltage (EXT5V_V) in volts to 3 dp. Either is "" if the
    output does not include it.
    """
    amps: dict[str, float] = {}
    volts: dict[str, float] = {}
    for line in output.splitlines():
        match = PMIC_ADC_LINE.match(line)
        if match is None:
            continue
        try:
            value = float(match["value"])
        except ValueError:
            continue
        (amps if match["kind"] == "A" else volts)[match["rail"]] = value

    rails = [rail for rail in amps if rail in volts]
    pmic_power_w = f"{sum(amps[rail] * volts[rail] for rail in rails):.2f}" if rails else ""
    input_v = volts.get(PMIC_INPUT_RAIL)
    input_voltage = f"{input_v:.3f}" if input_v is not None else ""
    return pmic_power_w, input_voltage


def read_pmic_power() -> tuple[str, str]:
    """Read (pmic_power_w, input_voltage) from the Pi 5 PMIC; ("", "") if unreadable (e.g. on a Pi 4)."""
    output = utils.run_cmd("sudo vcgencmd pmic_read_adc", ignore_errors=True, timeout=10)
    return parse_pmic_read_adc(output)


# How stale the latest HEART file on Azure must be before check_azure_connection() treats it as a local fault
# and reboots. The same threshold is applied to device uptime: the device is only held responsible for HEART
# staleness that accrued while it was up and able to upload, so we reboot only when the file has been stale
# for this long AND the device has been up at least this long (see check_azure_connection()).
HEART_STALE_THRESHOLD = timedelta(hours=6)
DEVICE_HEALTH_CFG = SensorCfg(
    sensor_type=api.SENSOR_TYPE.SYS,
    sensor_index=0,
    sensor_model="DeviceHealth",
    description="Internal device health",
    outputs=[
        Stream(
            "Health heartbeat stream",
            api.HEART_DS_TYPE_ID,
            HEART_STREAM_INDEX,
            format=api.FORMAT.LOG,
            fields=HEART_FIELDS,
            cloud_container=root_cfg.my_device.cc_for_system_records,
        ),
        Stream(
            "Warning log stream",
            api.WARNING_DS_TYPE_ID,
            WARNING_STREAM_INDEX,
            format=api.FORMAT.LOG,
            fields=WARNING_FIELDS,
            cloud_container=root_cfg.my_device.cc_for_system_records,
        ),
    ],
)


class DeviceHealth(Sensor):
    """Monitors device health and provides data as a RpiCore datastream.
    Produces the following data:
    - HEART (DS type ID) provides periodic heartbeats with device health data up to cloud storage.
    - WARNINGS (DS type ID) captures warning and error logs produced by any component, aggregates
      them, and sends them up to cloud storage.
    """

    def __init__(self, device_manager: DeviceManager | None = None) -> None:
        super().__init__(DEVICE_HEALTH_CFG)
        ######################################################################################################
        # Telemetry tracking
        ######################################################################################################
        self.last_ran = api.utc_now()
        self.device_id = root_cfg.my_device_id
        self.cum_bytes_written = 0
        self.cum_bytes_sent = 0
        self.last_ping_success_count_all = 0
        self.last_ping_failure_count_all = 0
        self.log_counter = 0
        self.device_manager = device_manager
        # UTC date of the last fan fault warning, so that it is raised at most once a day.
        self.fan_warned_date: date | None = None

    def run(self) -> None:
        """Main loop for the DeviceHealth sensor.

        This method is called when the thread is started.
        It runs in a loop, logging health data and warnings at regular intervals.
        """
        try:
            logger.info(f"Starting DeviceHealth thread {self!r}")

            while not self.stop_requested.is_set():
                try:
                    self.log_health()
                    self.log_warnings()
                    self.check_azure_connection()
                except Exception:
                    # A failure in a single iteration (e.g. a transient telemetry or journal error) must not
                    # kill the health monitor; log it and carry on so heartbeats keep flowing. The wait below
                    # is outside this handler so a persistent error can't spin the loop tightly.
                    logger.exception(f"{root_cfg.RAISE_WARN()}Error in DeviceHealth loop")

                # Set timer for next run.
                self.log_counter += 1
                sleep_time = root_cfg.my_device.heart_beat_frequency
                self.stop_requested.wait(sleep_time)
        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}Error in DeviceHealth thread")

    def log_health(self) -> None:
        """Logs device health data to the HEART datastream."""
        health = self.get_health()
        self.log(HEART_STREAM_INDEX, health)
        self.check_fan(health["fan_rpm"])

    def check_fan(self, fan_rpm: str) -> None:
        """Raise a warning if a device with fan_expected set has a fan fault.

        A fan that is driven but not spinning, or that was not detected at boot, is a fault. The warning is
        tagged with RAISE_WARN so it reaches the WARNING datastream, and is raised at most once per UTC day.
        """
        if not root_cfg.my_device.fan_expected:
            return
        message = FAN_FAULT_MESSAGES.get(fan_rpm)
        if message is None:
            return
        today = api.utc_now().date()
        if self.fan_warned_date == today:
            return
        self.fan_warned_date = today
        logger.warning(f"{root_cfg.RAISE_WARN()}{message}")

    def log_warnings(self) -> None:
        """Capture warning and error logs to the WARNING datastream.
        We get these from the system journal and log them to the WARNING datastream.
        We capture all logs with priority <=3 (Error), plus WARNING-level logs tagged with RAISE_WARN_TAG.
        Priorities are recorded as journald reported them.
        """
        if root_cfg.running_on_rpi:
            logs = get_logs(since=self.last_ran, min_priority=4)
            self.last_ran = api.utc_now()

            for log in logs:
                priority = int(log.get("priority", 4))
                # Errors and above qualify on priority alone. A WARNING (priority 4) qualifies only if it
                # carries the fault tag - a deliberate RAISE_WARN must reach the customer datastream, an
                # ordinary warning must not. The tag is matched anywhere in the message rather than at the
                # start because journald's MESSAGE field holds the *formatted* record, which setup_logger's
                # formatter has already prefixed with "<name> <LEVEL> [<thread>] " by the time we read it.
                if priority <= 3 or (priority == 4 and api.RAISE_WARN_TAG in str(log["message"])):
                    self.log(WARNING_STREAM_INDEX, log)

    def check_azure_connection(self) -> None:
        """Check that the Azure connection is working, and reboot the device if not.

        This check is quite conservative to avoid disrupting normal data collection during brief internet
        outages. We check that:
        - we have connectivity to Azure blob storage right now,
        - and that we have uploaded a HEART file for this device within HEART_STALE_THRESHOLD,
        - but we only perform this check between midnight and 2am to avoid rebooting during the day,
        - and only once the device has been up at least HEART_STALE_THRESHOLD.

        We only reboot when we can reach Azure but our own HEART uploads are stale, which points at a local
        fault that a reboot may clear. If we cannot reach Azure at all (likely an internet outage) or no HEART
        file exists yet, we log and take no further action.

        The uptime gate matters because the device is only responsible for HEART staleness that accrued
        while it was up and able to upload. A device that was powered off (or has only just booted) has not
        had the chance to refresh the file, so its stale file is expected, not a fault. This also makes the
        remediation loop-safe: HEART rows upload asynchronously (queued by log(), flushed to Azure only every
        JOURNAL_SYNC_FREQUENCY seconds), so a device that reboots on a stale file would otherwise re-run this
        check on its first loop iteration, see the same stale file, and reboot again. Because a freshly
        rebooted device cannot reach HEART_STALE_THRESHOLD of uptime again within the 2am window, it reboots
        at most once per window.
        """
        time_now = datetime.now(tz=UTC)
        if not (time(0, 0) <= time_now.time() < time(2, 0)):
            return

        uptime = time_now - datetime.fromtimestamp(psutil.boot_time(), tz=UTC)
        if uptime < HEART_STALE_THRESHOLD:
            # The device has not been up long enough to be held responsible for a stale HEART file (and has
            # not necessarily had time to flush a fresh one) - skip so we don't reboot on expected staleness.
            return

        cc = CloudConnector.get_instance(root_cfg.CLOUD_TYPE)
        try:
            last_heart_update_time = cc.get_last_file_modified_time(
                dst_container=root_cfg.my_device.cc_for_system_records,
                file_prefix=f"V3_HEART_{self.device_id}",
            )
        except Exception:
            # We could not reach Azure - treat as a transient outage rather than a local fault and do not
            # reboot.
            logger.warning(
                f"{root_cfg.RAISE_WARN()}Could not reach Azure to check HEART file freshness; "
                "skipping connectivity reboot check"
            )
            return

        if last_heart_update_time is None:
            # We can reach Azure but no HEART file exists yet for this device. Log and take no further action.
            logger.warning(
                f"{root_cfg.RAISE_WARN()}No HEART file found on Azure for {self.device_id}; "
                "skipping connectivity reboot check"
            )
            return

        age = time_now - last_heart_update_time

        if age >= HEART_STALE_THRESHOLD:
            msg = (
                f"Latest HEART file on Azure is {age} old (last modified {last_heart_update_time}), rebooting"
            )
            reboot.request_managed_reboot(msg, is_error=True)

    ##########################################################################################################
    # Diagnostics utility functions
    ##########################################################################################################
    def get_health(self, check_memory_usage: bool = True) -> dict[str, Any]:
        """Get the health of the device.

        check_memory_usage Set False to prevent recursion when used for diagnostics collection.
        """
        try:
            cpu_temp: str = ""
            fan_rpm: str = ""
            bytes_written = 0
            latest_bytes_written = 0
            bytes_sent = 0
            latest_bytes_sent = 0
            sc_mount_size = ""
            get_throttled_output = ""
            pmic_power_w = ""
            input_voltage = ""
            process_list_str = ""
            ssid = ""
            signal_strength = ""
            if root_cfg.running_on_rpi:
                cpu_temp = str(psutil.sensors_temperatures()["cpu_thermal"][0].current)
                fan_rpm = read_fan_rpm(COOLING_FAN_SYSFS_DIR, root_cfg.FAN_ZERO_RPM_RECHECK_SECONDS)

                # Get the connected SSID
                ssid, signal_strength = DeviceHealth.get_wifi_ssid_and_signal()

                # We need to call the "vcgencmd get_throttled" command to get the current throttled state
                # Output is "throttled=0x0"
                get_throttled_output = utils.run_cmd(
                    "sudo vcgencmd get_throttled", ignore_errors=True, grep_strs=["throttled"]
                )
                get_throttled_output = get_throttled_output.replace("throttled=", "")

                # Estimated board power and USB-C input voltage from the Pi 5 PMIC
                pmic_power_w, input_voltage = read_pmic_power()

                # Get the number of disk writes
                sdiskio = psutil.disk_io_counters()
                if sdiskio is not None:
                    latest_bytes_written = sdiskio.write_bytes
                bytes_written = max(latest_bytes_written - self.cum_bytes_written, 0)
                self.cum_bytes_written = latest_bytes_written

                # Get the latest number of bytes sent
                netio = psutil.net_io_counters()
                if netio is not None:
                    latest_bytes_sent = netio.bytes_sent
                bytes_sent = max(latest_bytes_sent - self.cum_bytes_sent, 0)
                self.cum_bytes_sent = latest_bytes_sent

                # Get the size of the /rpi_core mount
                usage = psutil.disk_usage(str(root_cfg.ROOT_WORKING_DIR))
                sc_mount_size = f"{usage.total / (1024**3):.2f} GB"

                # Running processes.
                # Drop any starting / or . characters.
                # And convert the process list to a simple comma-separated string with no {} or ' or "
                # characters.
                if root_cfg.system_cfg:
                    process_set = utils.check_running_processes(
                        search_string=f"{root_cfg.system_cfg.my_start_script}"
                    ).union(utils.check_running_processes(search_string="python "))
                    process_list_str = str(process_set).replace("{", "").replace("}", "")
                    process_list_str = process_list_str.replace("'", "").replace('"', "").strip()
                else:
                    process_list_str = ""

            # Check update status by getting the last modified time of the rpi_installer_ran file
            # This file is created when the rpi_installer.sh script is run and is used to track the last time
            # the system was updated
            last_update_time: str = ""
            rpi_installer_file = root_cfg.FLAGS_DIR / "rpi_installer_ran"
            if os.path.exists(rpi_installer_file):
                last_update_time = api.utc_to_iso_str(os.path.getmtime(rpi_installer_file))

            # Get the IP address of the wlan0 interface
            if root_cfg.running_on_rpi:
                target_interface = "wlan0"
            else:
                target_interface = "WiFi"
            ip_address: str = ""
            snicaddr = psutil.net_if_addrs().get(target_interface, [])
            if snicaddr:
                ip_addresses = [addr.address for addr in snicaddr if addr.family == socket.AF_INET]
                if ip_addresses:
                    ip_address = str(ip_addresses[0])

            # Packet loss - this is the number of ping failures divided by the number of pings sent
            if self.device_manager is None:
                packet_loss: float = 0.0
                ping_failure_count_run: int = 0
            else:
                ping_failure_count_run = self.device_manager.ping_failure_count_run
                fail_count = max(
                    self.device_manager.ping_failure_count_all - self.last_ping_failure_count_all, 0
                )
                success_count = max(
                    self.device_manager.ping_success_count_all - self.last_ping_success_count_all, 0
                )
                packet_loss = fail_count / (fail_count + success_count + 1)
                # Reset our local counts
                self.last_ping_failure_count_all = self.device_manager.ping_failure_count_all
                self.last_ping_success_count_all = self.device_manager.ping_success_count_all

            # Total memory
            memory = psutil.virtual_memory()
            total_memory_gb = round(memory.total / (1024**3), 2)

            # Memory usage - if greater than threshold then generate some diagnostics
            memory_usage = memory.percent
            if check_memory_usage and memory_usage > root_cfg.WARN_AT_MEMORY_PERCENT:
                if root_cfg.running_on_rpi:
                    DeviceHealth.log_top_memory_processes()
                    # Running low on free RAM can cause any OS process to be killed to free up memory, and
                    # can cause performance degradation; a controlled reboot recovers before that happens.
                    # This should be rare: the AsyncCloudConnector diverts its queue to the disk spool at
                    # SPOOL_AT_MEMORY_PERCENT, well before we get here.
                    if memory_usage > root_cfg.REBOOT_AT_MEMORY_PERCENT:
                        reboot.request_managed_reboot(
                            f"Memory usage {memory_usage}% > {root_cfg.REBOOT_AT_MEMORY_PERCENT}% "
                            "threshold, rebooting",
                            is_error=True,
                        )

            # Get the expidite version and user code version from the files
            # Stored in .expidite/user_code_version and .expidite/expidite_code_version
            expidite_version, user_code_version, python_version = root_cfg.get_version_info()

            health = {
                "boot_time": api.utc_to_iso_str(psutil.boot_time()),
                "last_update_time": str(last_update_time),
                # Returns the percentage of CPU usage since the last call to this function
                "cpu_percent": str(psutil.cpu_percent(0)),
                "total_memory_gb": str(total_memory_gb),
                "memory_percent": str(memory_usage),
                "memory_free": str(int(memory.available / 1000000)) + "M",
                "disk_percent": str(psutil.disk_usage("/").percent),
                "disk_bytes_written_in_period": str(bytes_written),
                "io_bytes_sent": str(bytes_sent),
                "expidite_mount_size": str(sc_mount_size),
                "expidite_mount_percent": str(psutil.disk_usage(str(root_cfg.ROOT_WORKING_DIR)).percent),
                "packet_loss": str(packet_loss),
                "current_ping_fail_run": str(ping_failure_count_run),
                "cpu_temperature": str(cpu_temp),
                "fan_rpm": fan_rpm,
                "ssid": ssid,
                "signal_strength": signal_strength,
                "ip_address": str(ip_address),
                "power_status": str(get_throttled_output),
                "pmic_power_w": pmic_power_w,
                "input_voltage": input_voltage,
                "process_list": process_list_str,
                "expidite_version": expidite_version,
                "user_code_version": user_code_version,
                "python_version": python_version,
            }

        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}Failed to get telemetry")
            # Return a complete, but empty dict because log() rejects a row that is missing any declared
            # field, so a partial dict here would raise in log_health() and (per the loop handler in run()),
            # cost us that heartbeat.
            health = dict.fromkeys(HEART_FIELDS, "")

        return health

    # Function to get diagnostics on the top 3 memory-using processes
    @staticmethod
    def log_top_memory_processes(num_processes: int = 5) -> None:
        # Create a list of all processes with their memory usage
        # It's possible for processes to disappear between the time we get the list and the time we log it so
        # we need to be careful about this
        processes = []
        for proc in psutil.process_iter(attrs=["pid", "name", "memory_info", "cmdline"]):
            try:
                # The memory_info is in a pmem object, so we need to extract the rss value. It can be None if
                # the process has gone away between listing and reading it, so we skip those.
                mem_info = proc.info["memory_info"]
                if mem_info is None:
                    continue
                processes.append((mem_info.rss, proc.info))
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                continue

        # Sort the list of processes by memory usage (rss) in descending order
        all_processes = sorted(processes, key=lambda x: x[0], reverse=True)
        top_processes = all_processes[:num_processes]

        # Format the information for the top processes
        log_string = f"Memory at {psutil.virtual_memory().percent}%; top processes: "
        for rss, info in top_processes:
            # Combine the command line arguments into a single string, but drop any words starting with "-".
            # cmdline can be None (e.g. for kernel threads), so default to an empty list.
            if root_cfg.running_on_rpi:
                cmd_line = " ".join([arg for arg in (info.get("cmdline") or []) if not arg.startswith("-")])
            else:
                cmd_line = info["name"]
            log_string += f"[{cmd_line}]({info['pid']})={rss / (1024**2):.2f}MB, "
        logger.warning(log_string)

    @staticmethod
    def get_wifi_ssid_and_signal() -> tuple[str, str]:
        """Get the SSID of the wlan0 interface.

        Returns:
            The SSID as a string, or "Not connected" if no SSID is found.
        """
        if root_cfg.running_on_rpi:
            return DeviceHealth.get_wifi_ssid_and_signal_on_rpi()

        if root_cfg.running_on_windows:
            return DeviceHealth.get_wifi_ssid_and_signal_on_windows()

        return ("Unsupported platform", "-1")

    @staticmethod
    def get_wifi_ssid_and_signal_on_rpi() -> tuple[str, str]:
        try:
            output = utils.run_cmd(
                cmd="nmcli -g SSID,IN-USE,SIGNAL device wifi | grep '*'", ignore_errors=True
            )
            # The return output contains a string like "SSID:*:95". We need to strip out the ":*" and return
            # just the SSID and the signal strength.
            if output:
                parts = output.split(":")
                if len(parts) >= 3:
                    ssid = parts[0]
                    signal_strength = str(int(parts[2]))
                    return (ssid, signal_strength)
                logger.warning(f"Unexpected nmcli output format: {output}")
                return ("Not connected", "0")
            logger.warning("No nmcli output")
            return ("Not connected", "0")
        except Exception as e:
            logger.warning(f"Failed to get SSID: {e}")
            return ("Not connected", "-1")

    @staticmethod
    def get_wifi_ssid_and_signal_on_windows() -> tuple[str, str]:
        try:
            output = subprocess.check_output(["netsh", "wlan", "show", "interfaces"], universal_newlines=True)
            for line in output.split("\n"):
                if "SSID" in line and "BSSID" not in line:
                    return (line.split(":")[1].strip(), "-1")
            return ("Not connected", "0")
        except subprocess.CalledProcessError:
            return ("Not connected", "-1")

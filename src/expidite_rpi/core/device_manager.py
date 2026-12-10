# Class to optionally manage:
# - Wifi
# - LED indicator status
import re
import shlex
import subprocess
from collections import deque
from enum import IntEnum, auto
from time import monotonic, sleep

from expidite_rpi.core import api, reboot
from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.core.diagnostics_bundle import DiagnosticsBundle
from expidite_rpi.utils import utils

logger = root_cfg.setup_logger("expidite")

# Matches the round trip time in a ping reply line, e.g. "64 bytes from 8.8.8.8: icmp_seq=1 time=14.2 ms".
_PING_RTT_RE = re.compile(r"time[=<]([\d.]+) ms")
# Number of recent good ping RTTs summarised in the ping logs (30 pings at 10s = 5 minutes).
PING_RTT_WINDOW = 30

# Wifi recovery schedule, timed from the first failed check of an unbroken run of failures: the five recovery
# steps run at 2, 4, 6, 8 and 10 minutes into each 20 minute cycle, and the device reboots after 2 hours.
RECOVERY_CYCLE_SECONDS = 20 * 60
RECOVERY_STEP_SECONDS = 2 * 60
RECOVERY_STEP_COUNT = 5
REBOOT_AFTER_SECONDS = 2 * 3600


def parse_ping_rtt_ms(ping_stdout: str) -> float | None:
    """Return the round trip time in ms from the output of a single ping, or None if there is no reply."""
    match = _PING_RTT_RE.search(ping_stdout)
    return float(match.group(1)) if match else None


class DeviceState(IntEnum):
    BOOTING = auto()
    WIFI_UP = auto()
    INTERNET_UP = auto()
    WIFI_FAILED = auto()


class DeviceManager:
    """Manages Wifi and the LED status indicator, if configured to do so:
    - Wifi recovery: attempt_wifi_recovery in the fleet config (DeviceCfg).
    - LEDs: manage_leds in system.cfg (SystemCfg). The installers set up led-manager.service, which shows
      the LED status, only if it is "Yes".
    """

    def __init__(self) -> None:
        if not root_cfg.system_cfg.is_valid:
            logger.error(f"{root_cfg.RAISE_WARN()}DeviceManager: system_cfg is None; exiting")
            return
        self.ping_failure_count_all = 0
        self.ping_success_count_all = 0
        self.ping_failure_count_run = 0
        self.ping_success_count_run = 0
        self.recent_rtts_ms: deque[float] = deque(maxlen=PING_RTT_WINDOW)
        # monotonic() time of the first failed check in the current run of failures; None while pings succeed.
        self.fail_run_start: float | None = None
        # (cycle, step) of the last recovery step run in the current run of failures.
        self.last_recovery_slot: tuple[int, int] | None = None
        self.reboot_requested = False
        self.led_timer: utils.RepeatTimer | None = None
        self.wifi_timer: utils.RepeatTimer | None = None
        self.diagnostics_upload_timer: utils.RepeatTimer | None = None
        self.current_state = DeviceState.BOOTING
        self.ping_check_interval = 10.0  # seconds

    def start(self) -> None:
        """Start the DeviceManager threads."""
        ######################################################################################################
        # Wifi management
        ######################################################################################################
        self.ping_failure_count_all = 0
        self.ping_success_count_all = 0
        self.ping_failure_count_run = 0
        self.ping_success_count_run = 0
        self.recent_rtts_ms = deque(maxlen=PING_RTT_WINDOW)
        self.fail_run_start = None
        self.last_recovery_slot = None
        self.reboot_requested = False
        self.last_ping_was_ok = False
        self.log_counter = 0
        self.wifi_log_frequency = 600  # In wifi timer callbacks (every 10s), so every 100 minutes
        self.client_wlan = "wlan0"
        if root_cfg.my_device.wifi_clients:
            self.inject_wifi_clients()

        # Start wifi management thread
        if root_cfg.running_on_rpi and root_cfg.my_device.attempt_wifi_recovery:
            self.wifi_timer = utils.RepeatTimer(
                interval=self.ping_check_interval, function=self.wifi_timer_callback
            )
            self.wifi_timer.start()
            logger.info("DeviceManager Wifi timer started")

        ######################################################################################################
        # LED status management
        ######################################################################################################
        self.current_state = DeviceState.BOOTING
        self.last_state_change_time = api.utc_now()
        self.red_led = False
        self.green_led = False
        # Start the LED management thread
        if (
            root_cfg.running_on_rpi
            and root_cfg.system_cfg is not None
            and root_cfg.system_cfg.manage_leds == "Yes"
        ):
            self.led_timer = utils.RepeatTimer(interval=5, function=self.led_timer_callback)
            self.led_timer.start()
            logger.info("DeviceManager LED timer started")

        if root_cfg.running_on_rpi:
            # We don't need to check often. These diagnostics are generated rarely and are not required in
            # real time.
            self.diagnostics_upload_timer = utils.RepeatTimer(
                interval=3600, function=self.diagnostics_upload_timer_callback
            )
            self.diagnostics_upload_timer.start()
            logger.info("Diagnostics Upload timer started")

    def stop(self) -> None:
        """Stop the DeviceManager threads."""
        if self.led_timer is not None:
            self.led_timer.cancel()
            logger.info("DeviceManager LED timer stopped")
        if self.wifi_timer is not None:
            self.wifi_timer.cancel()
            logger.info("DeviceManager Wifi timer stopped")
        if self.diagnostics_upload_timer is not None:
            self.diagnostics_upload_timer.cancel()
            logger.info("Diagnostics Upload timer stopped")

    ##########################################################################################################
    # LED management functions
    #
    # LED state FSM table
    #
    # State:            |Booting	 |Wifi up	    |Internet up	|Wifi failed|
    # LED  :            |Red*        |Green*	    |Green	        |Red**      |
    # Input[WifiUp]	    |Wifi up	 |-	            |-              |Wifi up    |
    # Input[GoodPing]   |-	         |Internet up	|-	            |-          |
    # Input[PingFail] 	|-	         |-     	    |Wifi up	    |-          |
    # Input[WifiDown]	|-	         |Wifi failed	|Wifi failed    |           |
    # *=blinking
    # **=slow blinking
    #
    # If, and only if, internet is up, then if device is in review mode, indicate that with a 3s on / 3s off
    # blink of the red LED.
    ##########################################################################################################

    # This function gets called every 5 seconds.
    # Set the LEDs to ON or OFF as appropriate given the current device state.
    def led_timer_callback(self) -> None:
        if root_cfg.my_device.leds_installed == api.LedsInstalled.RED_ONLY:
            self._set_leds_red_only()
        else:
            self._set_leds_red_and_green()

    def _set_leds_red_only(self) -> None:
        """We only have a red LED."""
        try:
            match self.current_state:
                case DeviceState.BOOTING:
                    # Red should be blinking
                    self.set_led_status("red", "blink:0.5:0.25")
                case DeviceState.WIFI_UP:
                    # Red should be blinking
                    self.set_led_status("red", "blink:2.0:0.25")
                case DeviceState.INTERNET_UP:
                    if root_cfg.REVIEW_MODE_FLAG.exists():
                        # 3s on, 3s off, to indicate device is in review mode.
                        self.set_led_status("red", "blink:6.0:3.0")
                    else:
                        # Happy status - blink once every 10s to show we're alive.
                        self.set_led_status("red", "blink:10.0:0.25")
                case DeviceState.WIFI_FAILED:
                    # Red should be on solid to indicate an issue
                    self.set_led_status("red", "blink:3.0:2.0")
        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}LED timer callback threw an exception")

    def _set_leds_red_and_green(self) -> None:
        """We have both red and green LEDs, so we can show more states."""
        try:
            match self.current_state:
                case DeviceState.BOOTING:
                    # Green should be off; red should be blinking
                    self.set_led_status("red", "blink:1.0:0.5")
                case DeviceState.WIFI_UP:
                    # Green should be blinking; red should be off
                    self.set_led_status("green", "blink:1.0:0.5")
                case DeviceState.INTERNET_UP:
                    if root_cfg.REVIEW_MODE_FLAG.exists():
                        # 3s on, 3s off, to indicate device is in review mode.
                        self.set_led_status("red", "blink:6.0:3.0")
                    else:
                        # Green should be on; red should be off.
                        self.set_led_status("green", "on")
                case DeviceState.WIFI_FAILED:
                    # Green should be off; red should be on
                    self.set_led_status("red", "on")
        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}LED timer callback threw an exception")

    def set_led_status(self, colour: str, status: str) -> None:
        """Update the LED status file which is read by the led_control script.

        Parameters:
            - colour: "red" or "green"
            - status: "on", "off", "blink",
        """
        try:
            with open(root_cfg.LED_STATUS_FILE, "w") as f:
                f.write(f"{colour}:{status}\n")
        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}set_led_status threw an exception")

    ##########################################################################################################
    # Wifi management functions
    ##########################################################################################################
    def inject_wifi_clients(self) -> None:
        # Inject the wifi clients via nmcli
        # This is done so that the device has out-of-the-box awareness of the wifi clients
        # We use the nmcli command to get the list of wifi clients
        self.wifi_clients = root_cfg.my_device.wifi_clients

        # Use nmcli to configure the client wifi connection if it doesn't already exist
        existing_connections = utils.run_cmd("sudo nmcli -t -f NAME connection show").split("\n")

        # Inject the wifi clients
        for client in self.wifi_clients:
            if (
                client.ssid is None
                or client.priority is None
                or client.pw is None
                or client.ssid == ""
                or client.priority == 0
            ):
                logger.warning(f"Skipping invalid wifi client: {client}")
                continue

            # Configure the wifi client
            if client.ssid not in existing_connections:
                logger.info(f"Adding client wifi connection {client.ssid} on {self.client_wlan}")
                wifi_security_args = self._get_wifi_security_args(client.pw)
                utils.run_cmd(
                    f"sudo nmcli connection add con-name {shlex.quote(client.ssid)} "
                    f"ifname {self.client_wlan} type wifi wifi.mode infrastructure "
                    f"wifi.ssid {shlex.quote(client.ssid)} "
                    f"{wifi_security_args} "
                    f"connection.autoconnect-priority {client.priority} "
                    f"ipv4.dns '8.8.8.8 8.8.4.4'"
                )
            else:
                logger.info(f"Client wifi connection {client.ssid} already exists")

    def _get_wifi_security_args(self, password: str) -> str:
        if password == "":
            return "wifi-sec.key-mgmt none"
        return f"wifi-sec.key-mgmt wpa-psk wifi-sec.psk {shlex.quote(password)}"

    def set_wifi_status(self, wifi_up: bool) -> None:
        if wifi_up:
            # We only check wifi status if ping has failed
            if self.current_state != DeviceState.WIFI_UP:
                self.current_state = DeviceState.WIFI_UP
                self.set_last_state_change_time()
        # Wifi failed
        elif self.current_state != DeviceState.WIFI_FAILED:
            self.current_state = DeviceState.WIFI_FAILED
            self.set_last_state_change_time()

    def set_ping_status(self, ping_successful: bool) -> None:
        if ping_successful:
            # We have good connectivity to the internet
            if self.current_state != DeviceState.INTERNET_UP:
                self.current_state = DeviceState.INTERNET_UP
                self.set_last_state_change_time()
        # Ping failed, but wifi might be up
        elif self.current_state == DeviceState.INTERNET_UP:
            self.current_state = DeviceState.WIFI_UP
            self.set_last_state_change_time()

    def set_last_state_change_time(self) -> None:
        self.last_state_change_time = api.utc_now()

    def get_time_since_last_state_change(self) -> float:
        currentTime = api.utc_now()
        return (currentTime - self.last_state_change_time).total_seconds()

    # Create a function for logging useful info
    def log_wifi_info(self) -> None:
        try:
            logger.info(utils.run_cmd("sudo nmcli -g SSID device wifi", ignore_errors=True))
            logger.info(utils.run_cmd("sudo ifconfig " + self.client_wlan, ignore_errors=True))
            logger.info(
                utils.run_cmd(
                    "sudo nmcli device wifi list ifname " + self.client_wlan,
                    grep_strs=["Infra"],
                    ignore_errors=True,
                )
            )
            logger.info(utils.run_cmd("sudo arp -n", ignore_errors=True))
        except Exception:
            # grep did not match any lines
            logger.exception(f"{root_cfg.RAISE_WARN()}log_wifi_info threw an exception")

    # Function to manage the AP wifi connection
    # We only enable the AP wifi connection if the client wifi connection is UP
    def wifi_timer_callback(self) -> None:
        try:
            # Test that internet connectivity is UP and working by pinging google DNS servers.
            # -c 1 means ping once, -W 2 means timeout after 2 seconds, which leaves headroom for slow links.
            ping = subprocess.run(
                ["ping", "-c", "1", "-W", "2", "8.8.8.8"],
                check=False,
                capture_output=True,
                text=True,
            )
            ping_ok = ping.returncode == 0

            if ping_ok:
                rtt_ms = parse_ping_rtt_ms(ping.stdout)
                if rtt_ms is not None:
                    self.recent_rtts_ms.append(rtt_ms)

            # Even if ICMP ping works, we still see situation where TCP can be failed (router issue).
            # We can identify this by running ss -tpn and checking for connections in SYN_SENT state which
            # indicates that the TCP handshake is not completing.
            ss_ok = (
                subprocess.run(
                    "ss -tpn 2>/dev/null | grep SYN_SENT",
                    shell=True,
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                ).returncode
                != 0
            )  # OK if SYN_SENT not found.
            if not ss_ok:
                logger.warning("Ping succeeded but ss check failed; re-running ss check to confirm")
                estab_ok = (
                    subprocess.run(
                        "ss -tpn 2>/dev/null | grep ESTAB",
                        shell=True,
                        check=False,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                    ).returncode
                    == 0
                )  # OK if ESTAB found
                if estab_ok:
                    ss_ok = True

            if not ping_ok or not ss_ok:
                self.action_on_ping_fail()
            else:
                self.action_on_ping_ok()

            # Log useful info and status periodically
            if self.log_counter % self.wifi_log_frequency == 0:
                self.log_wifi_info()
            self.log_counter += 1

        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}Wifi timer callback threw an exception")

    def action_on_ping_fail(self) -> None:
        # Track ping stats for logging purposes
        self.ping_failure_count_all += 1
        if self.last_ping_was_ok:
            self.ping_success_count_run = 0
            self.ping_failure_count_run = 0
        self.ping_failure_count_run += 1
        self.last_ping_was_ok = False
        if self.fail_run_start is None:
            # First failure of a new run: the wifi recovery schedule is timed from here.
            self.fail_run_start = monotonic()
            self.last_recovery_slot = None
        logger.info(
            f"Ping failure count run: {self.ping_failure_count_run}, all "
            f"(good/bad): {self.ping_success_count_all}/{self.ping_failure_count_all}; {self.rtt_summary()}"
        )

        # Set ping status so that the LEDs reflect this change
        self.set_ping_status(False)

        # Only check Wifi status if ping fails
        self.check_wifi_status()

        if root_cfg.my_device.attempt_wifi_recovery:
            self.attempt_wifi_recovery()

    def check_wifi_status(self) -> None:
        # This returns eg "GNX103510:*:95" where * means connected
        essid = utils.run_cmd("nmcli -g SSID,IN-USE,SIGNAL device wifi | grep '*'", ignore_errors=True)
        if len(essid) > 3:
            self.set_wifi_status(True)
            logger.info(f"Wifi is up: {essid}")
        else:
            self.set_wifi_status(False)
            logger.info("Not connected to a wireless access point")

    ##########################################################################################################
    # Attempt to recover WiFi.
    #
    # Possible recovery actions:
    # - Restart the wlan0 interface:  nmcli dev disconnect / connect wlan0
    # - Toggle radio:                 nmcli radio wifi off / on
    # - Reload NMCLI:                 nmcli general reload
    # - Explicit wifi connect:        nmcli dev wifi connect <SSID> password <password>
    # - Restart NetworkManager:       sudo systemctl restart NetworkManager
    # - Restart the device:           sudo reboot
    #
    # The schedule is timed from the first failed check of an unbroken run of failures; any successful check
    # ends the run and the next failure starts the schedule again. The first five recovery actions run in
    # order at 2, 4, 6, 8 and 10 minutes into each 20 minute cycle, so they repeat six times; each one runs
    # on the first check in its 2 minute slot. If that doesn't recover it, the device reboots after 2 hours.
    ##########################################################################################################
    def attempt_wifi_recovery(self) -> None:
        if self.fail_run_start is None:
            return
        elapsed = monotonic() - self.fail_run_start

        # Reboot after 2 hours. Data queued in memory will be spooled to disk first.
        if elapsed >= REBOOT_AFTER_SECONDS:
            if not self.reboot_requested:
                self.reboot_requested = True
                reboot.request_managed_reboot(
                    "Rebooting device due to no internet for >2 hours", is_error=True
                )
            return

        cycle, offset = divmod(int(elapsed), RECOVERY_CYCLE_SECONDS)
        step = offset // RECOVERY_STEP_SECONDS  # 0 = before the first step; 1-5 = a step; 6-9 = waiting
        if not 1 <= step <= RECOVERY_STEP_COUNT or (cycle, step) == self.last_recovery_slot:
            return
        self.last_recovery_slot = (cycle, step)
        logger.info(f"No internet for {elapsed / 60:.1f} minutes; wifi recovery step {step}")

        match step:
            case 1:
                logger.info("Restarting client wifi interface")
                utils.run_cmd("sudo nmcli dev disconnect " + self.client_wlan, ignore_errors=True)
                sleep(1)
                utils.run_cmd("sudo nmcli dev connect " + self.client_wlan, ignore_errors=True)
                sleep(1)

            case 2:
                logger.info("Toggle wifi radio")
                utils.run_cmd("sudo nmcli radio wifi off", ignore_errors=True)
                sleep(1)
                utils.run_cmd("sudo nmcli radio wifi on", ignore_errors=True)
                sleep(1)

            case 3:
                logger.info("Reloading NMCLI configuration")
                utils.run_cmd("sudo nmcli general reload", ignore_errors=True)
                sleep(1)

            case 4:
                logger.info("Explicitly connecting to wifi network")
                for client in self.wifi_clients:
                    if client.ssid is not None and client.pw is not None:
                        logger.info(f"Connecting to {client.ssid}")
                        wifi_connect_args = self._get_wifi_connect_args(client.pw)
                        utils.run_cmd(
                            f"sudo nmcli dev wifi connect {shlex.quote(client.ssid)}{wifi_connect_args}",
                            ignore_errors=True,
                        )
                        break
                sleep(1)

            case _:  # Step 5
                logger.info("Restarting NetworkManager")
                utils.run_cmd("sudo systemctl restart NetworkManager", ignore_errors=True)
                sleep(1)

    def _get_wifi_connect_args(self, password: str) -> str:
        if password == "":
            return ""
        return f" password {shlex.quote(password)}"

    def rtt_summary(self) -> str:
        """Summarise the recent good ping round trip times for the ping logs."""
        rtts = self.recent_rtts_ms
        if not rtts:
            return "no recent good ping RTTs"
        return (
            f"good ping RTT ms (last/min/avg/max of {len(rtts)}): "
            f"{rtts[-1]:.0f}/{min(rtts):.0f}/{sum(rtts) / len(rtts):.0f}/{max(rtts):.0f}"
        )

    def action_on_ping_ok(self) -> None:
        # Track ping stats for logging purposes
        self.ping_success_count_all += 1
        self.fail_run_start = None
        if not self.last_ping_was_ok:
            self.ping_failure_count_run = 0
            self.ping_success_count_run = 0
        self.ping_success_count_run += 1
        if self.ping_success_count_run % 30 == 0:
            logger.info(
                f"Ping successful count run: {self.ping_success_count_run}, all (good/bad): "
                f"{self.ping_success_count_all}/{self.ping_failure_count_all}; {self.rtt_summary()}"
            )

        # Set ping status so that the LEDs reflect this change
        self.set_ping_status(True)

        self.last_ping_was_ok = True

    @staticmethod
    def diagnostics_upload_timer_callback() -> None:
        try:
            DiagnosticsBundle.upload()
        except Exception:
            logger.exception(f"{root_cfg.RAISE_WARN()}Diagnostics upload callback threw an exception")

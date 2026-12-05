import importlib
import logging
import platform
import sys
import tempfile
from enum import Enum
from pathlib import Path
from typing import NamedTuple

import psutil

from expidite_rpi.core import api
from expidite_rpi.core.device_config_objects import FAILED_TO_LOAD, DeviceCfg, Keys, SystemCfg
from expidite_rpi.utils import utils_clean

##############################################################################################################
# System timers
#
# Collected here for easy review and mocking in tests
##############################################################################################################
# Frequency in seconds on which the DP worker thread is run
DP_FREQUENCY: float = 60
# Frequency in seconds on which the Journal sync thread is run
JOURNAL_SYNC_FREQUENCY: float = 60 * 3
# Seconds between polls of is_stop_requested / touch is_running flag in EdgeOrchestrator
WATCHDOG_FREQUENCY: float = 1
# Seconds DeviceHealth waits before re-reading a fan that is driven but reports 0 rpm, because a fan that has
# only just been switched on can briefly read 0.
FAN_ZERO_RPM_RECHECK_SECONDS: float = 3.0
# See also DeviceCfg class for:
# Frequency of health monitor heart beat logs
# - heart_beat_frequency: int = 60 * 10
# Default environmental sensor logging frequency in seconds
# - env_sensor_frequency: int = 60 * 10
# Max recording timer in seconds
# This limits how quickly the system will cleanly shutdown as we wait for all recording threads to complete.
# It also limits the duration of any recordings
# - max_recording_timer

##############################################################################################################
# Disk spool tuning (see cloud_connector/spool.py and AsyncCloudConnector)
#
# Uploads get one network attempt; on any failure the data is persisted to the disk spool (SPOOL_DIR) and
# retried from there by the drain thread. RAM (the upload queue) and TMP_DIR (a tmpfs on SD-card devices)
# therefore stay bounded during outages, and spooled data survives reboots.
##############################################################################################################
# How long cloud uploads must fail continuously with transient network errors before the device reports
# offline mode (a customer-facing fault). Telemetry only - the data path is the same online and offline.
# log_cloud_failure's fault-escalation threshold (_ESCALATE_AFTER_SECONDS) is derived from this constant.
SPOOL_OFFLINE_AFTER_SECONDS: float = 600.0
# Seconds between attempts to drain the spool back to the cloud (the first item of each drain pass doubles
# as the connectivity probe).
SPOOL_DRAIN_INTERVAL: float = 60.0
# Log a regular warning when system memory usage exceeds this percentage.
WARN_AT_MEMORY_PERCENT: float = 75.0
# Divert queued uploads straight to the disk spool when system memory usage exceeds this percentage
# (covers workers stuck in long network timeouts backing the queue up). Value must be comfortably below
# REBOOT_AT_MEMORY_PERCENT so data is spilled to disk long before the reboot.
SPOOL_AT_MEMORY_PERCENT: float = 90.0
# DeviceHealth triggers a managed reboot above this memory usage, as a last-resort recovery before the OS
# starts OOM-killing processes.
REBOOT_AT_MEMORY_PERCENT: float = 95.0
# Maximum total size of the disk spool. When exceeded, the oldest spooled video files are deleted first
# (videos are orders of magnitude larger than other data, so binning them preserves everything else).
SPOOL_MAX_BYTES: int = 16 * 1024**3
# Never let spooling reduce free disk space below this floor.
SPOOL_MIN_DISK_FREE_BYTES: int = 1024**3


##############################################################################################################
#
# Platform discovery
#
##############################################################################################################
def _get_pi_model() -> str:
    try:
        with open("/proc/device-tree/model") as model_file:
            return model_file.read()
    except FileNotFoundError:
        print("ERROR: proc/device-tree/model file not found. Are you running this on a Raspberry Pi?")
        return "Unknown"


class _PlatformFlags(NamedTuple):
    """The platform we are running on, as derived from the stdlib platform module."""

    linux: bool = False
    rpi: bool = False
    rpi5: bool = False
    pi_zero: bool = False
    windows: bool = False
    macos: bool = False
    azure: bool = False


def _detect_platform(platform_str: str, system: str, node: str) -> _PlatformFlags:
    """Identify the platform from the strings reported by the platform module.

    Kept as a pure function of those strings (rather than inline module code) so that detection can be
    tested for platforms other than the one the tests happen to be running on.
    """
    if "Linux" in platform_str:
        if "rpi" not in platform_str:
            return _PlatformFlags(linux=True)
        model = _get_pi_model()
        return _PlatformFlags(linux=True, rpi=True, rpi5="Pi 5" in model, pi_zero="Zero" in model)
    if "Windows" in platform_str:
        return _PlatformFlags(windows=True)
    if system == "Darwin":
        # macOS is a development / analysis machine, handled like Windows in the directory block below.
        # platform.platform() renders as either "macOS-26.5.1-..." or "Darwin-...", depending on whether the
        # macOS version lookup succeeds, so key off platform.system() which is always "Darwin".
        return _PlatformFlags(macos=True)
    if node.startswith("fv-az"):
        return _PlatformFlags(azure=True)
    raise NotImplementedError("Unknown platform: " + platform_str)


_platform = _detect_platform(platform.platform(), platform.system(), platform.node())
running_on_linux = _platform.linux
running_on_rpi = _platform.rpi
running_on_rpi5 = _platform.rpi5
running_on_pi_zero = _platform.pi_zero
running_on_windows = _platform.windows
running_on_macos = _platform.macos
running_on_azure = _platform.azure

DUMMY_MAC = "d01111111111"


# Get the MAC address of the device
def get_mac_address(interface_name: str) -> str:
    if not running_on_rpi:
        # get_mac_address is only supported on rpi; we dummy this out elsewhere
        return DUMMY_MAC
    addrs = psutil.net_if_addrs()
    if interface_name in addrs:
        for addr in addrs[interface_name]:
            if addr.family == psutil.AF_LINK:
                return str(addr.address)
    return ""


my_mac = get_mac_address("wlan0")
assert len(my_mac) > 0, f"Failed to get MAC address for wlan0 on {platform.platform()}"
my_device_id = my_mac.replace(":", "")


##############################################################################################################
#
# Platform-dependent directory structure
#
##############################################################################################################
if running_on_windows or running_on_macos:
    # Set paths for development mode where we're running everything locally on a laptop or desktop
    HOME_DIR: Path = Path.home()
    CODE_DIR: Path = Path(__file__).parent.parent.parent.parent.parent
    SC_CODE_DIR: Path = CODE_DIR / "expidite"
    CFG_DIR: Path = HOME_DIR / ".expidite"
    # We use a time string in the root_working_dir to avoid clashes when running multiple instances of RpiCore
    # on the same machine
    ROOT_WORKING_DIR: Path = Path(tempfile.gettempdir()) / "expidite" / api.utc_to_fname_str()
    DIAGS_DIR: Path = HOME_DIR / "expidite-diags"
    # In development mode persistence doesn't matter; keep the spool inside the per-run working dir so
    # concurrent test runs stay isolated.
    SPOOL_DIR: Path = ROOT_WORKING_DIR / "spool"
    assert HOME_DIR is not None, f"No 'code' directory found in path {Path.cwd()}"

elif running_on_rpi:
    # Check we're not running in the root context
    HOME_DIR = Path.home()
    CODE_DIR = Path(__file__).parent.parent.parent
    SC_CODE_DIR = CODE_DIR / "expidite"
    CFG_DIR = HOME_DIR / ".expidite"  # In the base user directory on the RPi
    ROOT_WORKING_DIR = Path("/expidite")
    DIAGS_DIR = Path("/expidite-diags")
    # On persistent storage (created by rpi_installer.sh) so spooled data survives reboot; /expidite is a
    # tmpfs on SD-card devices.
    SPOOL_DIR = Path("/expidite-spool")
    utils_clean.create_root_working_dir(ROOT_WORKING_DIR)

elif running_on_linux:
    # This is Docker on Linux
    HOME_DIR = Path("/app")
    CODE_DIR = Path("/app")
    SC_CODE_DIR = Path("/app")
    CFG_DIR = Path("/run/secrets")
    ROOT_WORKING_DIR = Path("/expidite")
    DIAGS_DIR = Path("/expidite-diags")  # Deliberately separate, so that it survives reboot.
    SPOOL_DIR = Path("/expidite-spool")  # Deliberately separate, so that it survives reboot.
    utils_clean.create_root_working_dir(ROOT_WORKING_DIR)
else:
    raise NotImplementedError("Unknown platform: " + platform.platform())

TMP_DIR: Path = ROOT_WORKING_DIR / "tmp"
LOG_DIR: Path = ROOT_WORKING_DIR / "logs"
TEST_DIR: Path = SC_CODE_DIR / "test"
FLAGS_DIR: Path = CFG_DIR / "flags"  # For persistent flags
TMP_FLAGS_DIR: Path = TMP_DIR / "tmp_flags"  # For transient flags


##############################################################################################################
# RpiCore uses 3 directories on the edge device:
# - EDGE_PROCESSING_DIR for recordings that need to be processed
# - EDGE_STAGING_DIR for open journal files that are storing data output by processing
# - EDGE_UPLOAD_DIR for files that are ready for upload, including closed journals
##############################################################################################################
EDGE_PROCESSING_DIR = ROOT_WORKING_DIR / "processing"  # Awaiting DP processing
EDGE_STAGING_DIR = ROOT_WORKING_DIR / "staging"  # Journals awaiting flush
EDGE_UPLOAD_DIR = ROOT_WORKING_DIR / "upload"  # Any file awaiting upload
dirs = [
    TMP_DIR,
    LOG_DIR,
    TEST_DIR,
    FLAGS_DIR,
    TMP_FLAGS_DIR,
    EDGE_PROCESSING_DIR,
    EDGE_STAGING_DIR,
    EDGE_UPLOAD_DIR,
]
for d in dirs:
    if not d.exists():
        d.mkdir(parents=True, exist_ok=True)

KEYS_FILE: Path = CFG_DIR / "keys.env"
SYSTEM_CFG_FILE: Path = CFG_DIR / "system.cfg"
EXPIDITE_VERSION_FILE: Path = CFG_DIR / "expidite_code_version"
USER_CODE_VERSION_FILE: Path = CFG_DIR / "user_code_version"


##############################################################################################################
# PERSISTENT FLAGS
# Set in FLAGS_DIR in persistent storage
##############################################################################################################
# Used by the CLI and RpiCore.py to start / stop RpiCore
STOP_EXPIDITE_FLAG = FLAGS_DIR / "STOP_EXPIDITE_FLAG"
RESTART_EXPIDITE_FLAG = FLAGS_DIR / "RESTART_EXPIDITE_FLAG"
# Used to indicate we're in review mode (ie enabling manual review of video or I2C sensor output)
# Logic in Sensor will clear the flag after 30 minutes, but making it persistent means it you can trigger
# review mode faster by just rebooting the device rather than waiting for the ~10min env timer to expire.
REVIEW_MODE_FLAG = FLAGS_DIR / "IN_REVIEW_MODE_FLAG"

##############################################################################################################
# TRANSIENT FLAGS
# Set in TMP_FLAGS_DIR and lost on reboot
##############################################################################################################
# Used by EdgeOrchestrator to check if RpiCore is running
EXPIDITE_IS_RUNNING_FLAG = TMP_FLAGS_DIR / "EXPIDITE_IS_RUNNING_FLAG"
# Used to control the LED status indicator
LED_STATUS_FILE = TMP_FLAGS_DIR / "LED_STATUS"
# Used to trigger sensors to take on-demand readings
# BCLI will write the duration of recording to the file in seconds
SENSOR_TRIGGER_FLAG = TMP_FLAGS_DIR / "SENSOR_TRIGGER_FLAG"


##############################################################################################################
# Software testing flag
##############################################################################################################
class SOFTWARE_TEST_MODE(Enum):
    """Test modes for the RpiCore."""

    LIVE = "live"
    TESTING = "testing"


ST_MODE: SOFTWARE_TEST_MODE = SOFTWARE_TEST_MODE.LIVE

##############################################################################################################
# Set up logging
#
# The logging level is a combination of:
# - the value set in config
# - the value requested by the calling module (default is INFO)
#
# There is update code at the end of this file that sets the level once we've loaded config.
##############################################################################################################
_DEFAULT_LOG: Path | None = None
_LOG_LEVEL = logging.INFO
_MAX_LOG_MESSAGE_LENGTH = 16384


class _TruncatingFormatter(logging.Formatter):
    """Truncate log messages to prevent systemd journal from splitting them into multiple entries.

    Systemd chunks log messages longer than 32KB, so if we don't truncate them here, then when we read them
    back for sending as journals, we end up reading each 32KB chunk as a separate log message.

    Limiting them to a smaller size than that limit also helps keep the log file more manageable and readable.
    """

    def format(self, record: logging.LogRecord) -> str:
        result = super().format(record)
        if len(result) > _MAX_LOG_MESSAGE_LENGTH:
            return result[:_MAX_LOG_MESSAGE_LENGTH] + " ...[truncated]"
        return result


def set_log_level(level: int) -> None:
    global _LOG_LEVEL
    _LOG_LEVEL = min(level, _LOG_LEVEL)
    module_logger = logging.getLogger("expidite")
    module_logger.setLevel(level)
    module_logger.debug("Debug logging enabled for expidite")


class _SuppressShutdownFaultsFilter(logging.Filter):
    """Drop RAISE_WARNING fault records while a graceful stop is in progress.

    During a deliberate shutdown (STOP_EXPIDITE_FLAG set by `systemctl stop`, a BCLI/IoT Hub reboot, or the
    installer's graceful stop) systemd SIGTERMs the whole service cgroup, so in-flight operations - a
    running rpicam-vid, an open upload - are interrupted and raise errors that would otherwise surface as
    customer-facing faults. Those are expected teardown noise, not real faults, so they are suppressed
    outright. Only WARNING+ records carrying the fault tag are candidates, so the flag file is stat-ed
    for just the handful of such records, not on the normal logging hot path.

    The reboot module is exempted: its faults ("did not stop within Ns; rebooting anyway", "error flushing
    before reboot") report on the shutdown/reboot itself and are exactly what an operator needs to see when
    a graceful stop misbehaves - suppressing them would hide the failure we most want visible.

    Note: this only filters loggers created via setup_logger (below), which attaches it to their handlers.
    User sensor code (e.g. bee_ops) is covered as long as it logs through setup_logger("<name>"); a sensor
    that builds its own logging some other way would bypass this suppression.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        if record.module == "reboot":
            return True
        if record.levelno >= logging.WARNING and api.RAISE_WARN_TAG in record.getMessage():
            return not STOP_EXPIDITE_FLAG.exists()
        return True


# Single shared instance - the filter is stateless, so one instance can guard every handler.
_shutdown_fault_filter = _SuppressShutdownFaultsFilter()


def _syslog_identifier() -> str:
    """Return a stable, human-readable identifier for journald logs.

    Normally this is the basename of the launch script (e.g. "run_my_sensor.py"). When the
    process is started with `python -m pkg.mod`, CPython sets sys.argv[0] to the literal "-m"
    while the module is being located, and only rewrites it to the module path afterwards.
    Handlers built during that window (e.g. via package-import-time setup_logger calls) would
    otherwise be stamped "-m", so we recover the real module name from sys.orig_argv instead.
    """
    argv0 = Path(sys.argv[0]).name
    if argv0 and not argv0.startswith("-"):
        return argv0
    orig: list[str] = getattr(sys, "orig_argv", [])
    if "-m" in orig and orig.index("-m") + 1 < len(orig):
        module = orig[orig.index("-m") + 1]
        if module:
            return module.rsplit(".", 1)[-1]
    return "expidite"


def setup_logger(name: str, level: int | None = None) -> logging.Logger:
    global _DEFAULT_LOG
    if level is not None:
        set_log_level(level)
    if running_on_rpi:
        from systemd.journal import JournalHandler as JournaldLogHandler  # type: ignore

        logger = logging.getLogger(name)
        logger.setLevel(_LOG_LEVEL)
        if len(logger.handlers) == 0:
            handler = JournaldLogHandler(SYSLOG_IDENTIFIER=_syslog_identifier())
            handler.setFormatter(_TruncatingFormatter("%(name)s %(levelname)-6s [%(thread)d] %(message)s"))
            handler.addFilter(_shutdown_fault_filter)
            logger.addHandler(handler)
    else:  # elif root_cfg.running_on_windows
        logger = logging.getLogger(name)
        logger.setLevel(_LOG_LEVEL)
        formatter = logging.Formatter("%(asctime)-15s %(name)-6s %(levelname)-6s [%(thread)d] %(message)s")

        # By default, we always want to log to a file
        # Check whether there are any FileHander handlers already
        file_handler_count = 0
        for handler in logger.handlers:
            if isinstance(handler, logging.FileHandler):
                file_handler_count += 1
                handler.setLevel(_LOG_LEVEL)
            elif isinstance(handler, logging.StreamHandler):
                handler.setLevel(_LOG_LEVEL)

        # Create a console handler and set the log level
        # Check if we've already added a console handler
        if len(logger.handlers) == 0:
            console_handler = logging.StreamHandler(sys.stdout)
            console_handler.setLevel(_LOG_LEVEL)
            console_handler.setFormatter(formatter)
            console_handler.addFilter(_shutdown_fault_filter)
            logger.addHandler(console_handler)

        if _DEFAULT_LOG is None:
            _DEFAULT_LOG = LOG_DIR / f"default_{api.utc_to_fname_str()}.log"
        if not _DEFAULT_LOG.parent.exists():
            _DEFAULT_LOG.parent.mkdir(parents=True, exist_ok=True)
        if file_handler_count == 0:
            handler = logging.FileHandler(_DEFAULT_LOG)
            handler.setLevel(_LOG_LEVEL)
            handler.setFormatter(formatter)
            handler.addFilter(_shutdown_fault_filter)
            logger.addHandler(handler)
            print(f"Logging {name} to default file: {_DEFAULT_LOG} at level {_LOG_LEVEL}")

    logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(logging.WARNING)
    logging.getLogger("azure").setLevel(logging.WARNING)
    logging.getLogger("PIL").setLevel(logging.WARNING)
    return logger


def RAISE_WARN() -> str:
    return f"{api.RAISE_WARN_TAG}_{my_device_id}: "


logger = setup_logger("expidite")


##############################################################################################################
# Load the keys.env file
##############################################################################################################
def _load_keys() -> Keys | None:
    if not KEYS_FILE.exists():
        print("#################################################################")
        print(f"# Keys file {KEYS_FILE} does not exist")
        print("#################################################################")
        return None

    try:
        # Create a new Keys class with the env_file set in the model_config
        keys = Keys(_env_file=KEYS_FILE, _env_file_encoding="utf-8")  # type: ignore[call-arg]
        if keys.cloud_storage_key == FAILED_TO_LOAD:
            print("#################################################################")
            print(f"# WARNING: cloud_storage_key not set in {KEYS_FILE}")
            print("#################################################################")
        return keys
    except Exception as e:
        print("#################################################################")
        print(f"Failed to load keys from {KEYS_FILE}: {e}")
        print("#################################################################")
        return None


keys = _load_keys()


def check_keys() -> tuple[bool, str]:
    """Check the keys.env file exists and has loaded; provided a helpful display string if not."""
    CFG_DIR.mkdir(parents=True, exist_ok=True)
    success = False
    error = ""
    if not KEYS_FILE.exists():
        error = f"Keys file {KEYS_FILE} does not exist. Please create it and set the 'cloud_storage_key' key."
    elif (KEYS_FILE.exists()) and (
        (keys is None) or (keys.cloud_storage_key is None) or (keys.cloud_storage_key == FAILED_TO_LOAD)
    ):
        error = f"Keys file {KEYS_FILE} exists but 'cloud_storage_key' key not set."
    else:
        success = True
        error = "Keys loaded successfully."

    return success, error


##############################################################################################################
# Load system.cfg configuration
##############################################################################################################
def _load_system_cfg() -> SystemCfg:
    if not SYSTEM_CFG_FILE.exists():
        print("#################################################################")
        print(f"# {SYSTEM_CFG_FILE} does not exist")
        print("#################################################################")
        logger.error(f"{RAISE_WARN()}{SYSTEM_CFG_FILE} does not exist")
        return SystemCfg()

    try:
        # Use the Keys class to load the configuration
        logger.info(f"Loading {SYSTEM_CFG_FILE}...")
        cfg = SystemCfg(_env_file=SYSTEM_CFG_FILE, _env_file_encoding="utf-8")  # type: ignore[call-arg]
        # Everything else has defaults, so just check the mandatory fields have been loaded.
        cfg.is_valid = FAILED_TO_LOAD not in {cfg.my_git_repo_url, cfg.my_fleet_config, cfg.my_start_script}
        return cfg
    except Exception as e:
        print("#################################################################")
        print(f"Failed to load {SYSTEM_CFG_FILE}: {e}")
        print("#################################################################")
        logger.exception(f"{RAISE_WARN()}Failed to load {SYSTEM_CFG_FILE}")
        return SystemCfg()


system_cfg = _load_system_cfg()


##############################################################################################################
# Cloud configuration
##############################################################################################################
class CloudType(Enum):
    """Enum for the supported cloud types."""

    AZURE = "azure"
    SYNC_AZURE = "sync_azure"  # Enforced synchronous mode
    LOCAL_EMULATOR = "local"


CLOUD_TYPE: CloudType = CloudType.AZURE
if system_cfg and system_cfg.use_local_cloud.lower() == "yes":
    CLOUD_TYPE = CloudType.LOCAL_EMULATOR


##############################################################################################################
# Store the provided inventory
##############################################################################################################
DUMMY_DEVICE = DeviceCfg(
    name="DUMMY",
    device_id=my_device_id,
    notes="DUMMY device config for case where none supplied in system.cfg",
    dp_trees_create_method=None,
)
INVENTORY: dict[str, DeviceCfg] = {}
my_device: DeviceCfg = DUMMY_DEVICE


def load_configuration() -> list[DeviceCfg] | None:
    """Load the inventory using the my_fleet_config value defined in SystemCfg class."""
    inventory: list[DeviceCfg] = []
    if system_cfg and system_cfg.my_fleet_config and system_cfg.my_fleet_config != FAILED_TO_LOAD:
        # Try to load the fleet config by instantiating the class
        try:
            module_path, obj_name = system_cfg.my_fleet_config.rsplit(".", 1)
            module = importlib.import_module(module_path)
            inventory = getattr(module, obj_name)
        except Exception:
            logger.exception(f"{RAISE_WARN()}Failed to load config from {system_cfg.my_fleet_config}")
    else:
        logger.error(f"{RAISE_WARN()}my_fleet_config not set in {SYSTEM_CFG_FILE}")

    return inventory


def set_inventory(inventory: list[DeviceCfg]) -> dict[str, DeviceCfg]:
    """Reload the inventory from the config file.
    It is assumed that the config has already been validated by RpiCore.configure().
    """
    global my_device

    for device in inventory:
        INVENTORY[device.device_id] = device
    if my_device_id in INVENTORY:
        my_device = INVENTORY[my_device_id]
        if my_device.log_level < _LOG_LEVEL:
            logger.info(f"Setting log level in inventory from {_LOG_LEVEL!s} to {my_device.log_level!s}")
            set_log_level(my_device.log_level)
    else:
        logger.error(f"{RAISE_WARN()}Device ID {my_device_id} not found in inventory")
    logger.info(f"Inventory reloaded: found {len(INVENTORY)} devices")

    return INVENTORY


def update_my_device_id(new_device_id: str) -> None:
    """Function used in testing to change the device_id."""
    global my_device_id, my_device
    assert len(new_device_id) == 12, f"Invalid device_id: {new_device_id}"
    my_device_id = new_device_id
    if my_device_id in INVENTORY:
        my_device = INVENTORY[my_device_id]


def display_config(device_id: str | None = None) -> str:
    if device_id is None:
        device_id = my_device_id

    # We want to display the my_device dataclass hierarchy of objects in a clean way
    display_str = f"Device: {device_id}\n"
    display_str += INVENTORY[device_id].display()
    return display_str


def get_version_info() -> tuple[str, str, str]:
    """Get the version string of the expidite code, the user code, and Python."""
    expidite_version = "unknown"
    user_code_version = "unknown"
    if EXPIDITE_VERSION_FILE.exists():
        with open(EXPIDITE_VERSION_FILE) as f:
            expidite_version = f.read().strip()
    if USER_CODE_VERSION_FILE.exists():
        with open(USER_CODE_VERSION_FILE) as f:
            user_code_version = f.read().strip()

    return expidite_version, user_code_version, platform.python_version()

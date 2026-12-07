import shutil
import threading
import time
from collections.abc import Generator
from pathlib import Path

import pytest

from expidite_rpi.core import configuration as root_cfg
from expidite_rpi.core.cloud_connector import CloudConnector
from expidite_rpi.core.device_config_objects import DeviceCfg, Keys, SystemCfg
from expidite_rpi.utils.rpi_emulator import RpiEmulator

# Set up logger for test execution
test_logger = root_cfg.setup_logger("expidite")

# Simple ANSI color codes
GREEN = "\033[92m"
RED = "\033[91m"
YELLOW = "\033[93m"
RESET = "\033[0m"


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    tr = terminalreporter
    tr.write_sep("=", "Test Results Summary")
    reports = tr.getreports("passed") + tr.getreports("failed") + tr.getreports("skipped")

    for rep in reports:
        duration = getattr(rep, "duration", None)
        outcome = rep.outcome.upper()

        match outcome:
            case "PASSED":
                outcome_colored = f"{GREEN}{outcome}{RESET}"
            case "FAILED":
                outcome_colored = f"{RED}{outcome}{RESET}"
            case "SKIPPED":
                outcome_colored = f"{YELLOW}{outcome}{RESET}"
            case _:
                outcome_colored = outcome

        test_name = rep.nodeid.split("::")[-1]
        tr.write_line(f"{test_name} - {outcome_colored} - {duration:.3f}s")


@pytest.fixture(autouse=True)
def log_test_lifecycle(request):
    """Pytest fixture that automatically logs the start and end of every test.

    This runs for all tests without requiring a decorator.
    """
    test_name = request.node.name
    module_name = request.node.module.__name__ if request.node.module else "unknown"

    # Log test start
    start_time = time.time()
    test_logger.info(f"[PYTEST START] {module_name}::{test_name}")

    yield  # This is where the test runs

    # Log test end
    duration = time.time() - start_time
    if hasattr(request.node, "rep_call"):
        test_result = "PASSED" if not request.node.rep_call.failed else "FAILED"
    else:
        test_result = "UNKNOWN"

    if test_result == "PASSED":
        test_logger.info(
            f"[PYTEST END] {module_name}::{test_name} - {test_result} (Duration: {duration:.3f}s)"
        )
    else:
        test_logger.error(
            f"[PYTEST END] {module_name}::{test_name} - {test_result} (Duration: {duration:.3f}s)"
        )


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """Hook to capture test results for the log_test_lifecycle fixture."""
    outcome = yield
    rep = outcome.get_result()
    setattr(item, f"rep_{rep.when}", rep)


# A well-formed connection string for a storage account that cannot exist: ".invalid" names never resolve.
UNIT_TEST_CLOUD_STORAGE_KEY = (
    "DefaultEndpointsProtocol=https;AccountName=unittest;AccountKey=dW5pdHRlc3Q=;"
    "BlobEndpoint=https://unittest.invalid"
)
EXAMPLE_SYSTEM_CFG = Path(__file__).parent.parent / "src" / "expidite_rpi" / "example" / "system.cfg"


@pytest.fixture(scope="session")
def unit_test_cfg_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A stand-in for ~/.expidite, holding the example system.cfg and a keys.env with the unit test key."""
    cfg_dir = tmp_path_factory.mktemp("expidite_cfg")
    (cfg_dir / "keys.env").write_text(
        f'cloud_storage_key="{UNIT_TEST_CLOUD_STORAGE_KEY}"\n', encoding="utf-8"
    )
    shutil.copy(EXAMPLE_SYSTEM_CFG, cfg_dir / "system.cfg")
    return cfg_dir


@pytest.fixture(autouse=True)
def isolate_unit_tests_from_cloud(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, unit_test_cfg_dir: Path
) -> None:
    """Keep every test marked unittest away from real cloud storage and from the files in ~/.expidite.

    A unit test gets the local cloud emulator, a storage key that cannot connect to anything, and the example
    system configuration. So it can neither read nor write real cloud storage, and it passes on a machine
    that has no keys.env or system.cfg, such as the GitHub Actions runner.

    Tests without the marker are left with the machine's own configuration: they are the ones that exercise
    real cloud storage.
    """
    if request.node.get_closest_marker("unittest") is None:
        return
    keys_file = unit_test_cfg_dir / "keys.env"
    system_cfg_file = unit_test_cfg_dir / "system.cfg"
    monkeypatch.setattr(root_cfg, "KEYS_FILE", keys_file)
    monkeypatch.setattr(root_cfg, "keys", Keys(cloud_storage_key=UNIT_TEST_CLOUD_STORAGE_KEY))
    system_cfg = SystemCfg(_env_file=system_cfg_file, is_valid=True)  # type: ignore[call-arg]
    monkeypatch.setattr(root_cfg, "SYSTEM_CFG_FILE", system_cfg_file)
    monkeypatch.setattr(root_cfg, "system_cfg", system_cfg)
    monkeypatch.setattr(root_cfg, "CLOUD_TYPE", root_cfg.CloudType.LOCAL_EMULATOR)


@pytest.fixture(autouse=True)
def shutdown_cloud_connector(monkeypatch: pytest.MonkeyPatch) -> Generator[None]:
    """Shut down the CloudConnector a test leaves behind, pausing only if a connector was created.

    Every connector class runs CloudConnector.__init__, so wrapping it shows whether one was created while
    the test ran, by the test or by a thread it started. The pause gives a connector's background threads
    time to exit before the next test. Most tests create no connector (the fakes built with __new__ don't
    count: they have no threads) and so skip the pause.
    """
    connector_created = threading.Event()
    original_init = CloudConnector.__init__

    def tracking_init(self: CloudConnector) -> None:
        original_init(self)
        connector_created.set()

    monkeypatch.setattr(CloudConnector, "__init__", tracking_init)
    yield
    # Shut down whichever CloudConnector the test left behind, so that the next test starts without one.
    CloudConnector.shutdown_instance()
    if connector_created.is_set():
        time.sleep(1)


@pytest.fixture
def inventory() -> list[DeviceCfg]:
    """Pytest fixture that should be overridden in each test to provide device inventory.

    This fixture should be defined in each test class or test file that uses rpi_emulator.
    This default will use the inventory defined in the CFG_DIR/system.cfg file.

    Example usage in test:
        @pytest.fixture
        def inventory(self) -> List[DeviceCfg]:
            return [
                DeviceCfg(
                    name="TestDevice",
                    device_id="d01111111111",
                    dp_trees_create_method=create_test_device,
                ),
            ]
    """
    try:
        inventory = root_cfg.load_configuration()
        if inventory is None:
            msg = "Failed to load inventory from configuration"
            raise RuntimeError(msg)
        return inventory
    except Exception as e:
        msg = f"Failed to load inventory from configuration: {e}"
        raise RuntimeError(msg) from e


@pytest.fixture
def rpi_emulator(inventory: list[DeviceCfg]) -> Generator[RpiEmulator]:
    """Pytest fixture that provides an RpiEmulator instance with mocked timers.

    Automatically applies mock_timers to the provided inventory.

    Requires an 'inventory' fixture to be defined in the test.

    Usage:
        @pytest.fixture
        def inventory(self) -> List[DeviceCfg]:
            return [DeviceCfg(...)]

        @pytest.mark.unittest
        def test_my_sensor(self, rpi_emulator: RpiEmulator):
            rpi_emulator.set_recording_cap(1, type_id="MYSENSOR")
            # inventory is already mocked with timers
            # test code here...
    """
    with RpiEmulator.get_instance() as emulator:
        # Automatically mock timers for the provided inventory
        mocked_inventory = emulator.mock_timers(inventory)
        # Store the mocked inventory on the emulator for easy access
        emulator.inventory = mocked_inventory
        yield emulator

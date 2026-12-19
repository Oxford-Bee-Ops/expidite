# filepath: rpi_core/__init__.py

# Re-export specific classes and modules. They are imported lazily (PEP 562) so that importing a submodule,
# such as expidite_rpi.core.configuration from the management service or bcli, does not load RpiCore and with
# it pandas, pyarrow and the rest of the data stack.
import importlib
import importlib.metadata
import os
from typing import TYPE_CHECKING, Any

# Blinka 10+ prompts to install missing platform packages on `import board` in interactive terminals,
# including optional PWM and NeoPixel backends that we do not use. Disable this automatic check and
# installation prompt before any `import board`. We do require gpiod, but that is automatically installed as
# part of the OS.
os.environ.setdefault("BLINKA_SKIP_DEPENDENCY_CHECK", "1")

if TYPE_CHECKING:
    from .core import api, configuration, file_naming
    from .core.device_config_objects import DeviceCfg, WifiClient
    from .core.dp import DataProcessor
    from .core.dp_config_objects import DataProcessorCfg, SensorCfg, Stream
    from .core.dp_tree import DPtree
    from .core.sensor import Sensor
    from .rpi_core import RpiCore
    from .utils import rpi_emulator

try:
    __version__: str = importlib.metadata.version("expidite")
except importlib.metadata.PackageNotFoundError:
    __version__ = "unknown"

# Public name -> (module relative to this package, attribute in that module, or None for the module itself)
_LAZY_IMPORTS: dict[str, tuple[str, str | None]] = {
    "DPtree": (".core.dp_tree", "DPtree"),
    "DataProcessor": (".core.dp", "DataProcessor"),
    "DataProcessorCfg": (".core.dp_config_objects", "DataProcessorCfg"),
    "DeviceCfg": (".core.device_config_objects", "DeviceCfg"),
    "RpiCore": (".rpi_core", "RpiCore"),
    "Sensor": (".core.sensor", "Sensor"),
    "SensorCfg": (".core.dp_config_objects", "SensorCfg"),
    "Stream": (".core.dp_config_objects", "Stream"),
    "WifiClient": (".core.device_config_objects", "WifiClient"),
    "api": (".core.api", None),
    "configuration": (".core.configuration", None),
    "file_naming": (".core.file_naming", None),
    "rpi_emulator": (".utils.rpi_emulator", None),
}

__all__ = [
    "DPtree",
    "DataProcessor",
    "DataProcessorCfg",
    "DeviceCfg",
    "RpiCore",
    "Sensor",
    "SensorCfg",
    "Stream",
    "WifiClient",
    "api",
    "configuration",
    "file_naming",
    "rpi_emulator",
]


def __getattr__(name: str) -> Any:  # noqa: ANN401
    try:
        module_name, attr = _LAZY_IMPORTS[name]
    except KeyError:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg) from None
    module = importlib.import_module(module_name, __name__)
    value = module if attr is None else getattr(module, attr)
    globals()[name] = value  # Cache it so __getattr__ is not called again for this name
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))

import os
import sys

# Vendored 'ftrack_api' must be importable before anything imports it.
#   It is vendored to avoid its strict dependency pins
#   (e.g. 'websocket-client<1') in the dependency package.
_VENDOR_PYTHON_DIR = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "vendor", "python"
)
if _VENDOR_PYTHON_DIR not in sys.path:
    sys.path.insert(0, _VENDOR_PYTHON_DIR)

from .version import __version__  # noqa: E402
from .ftrack_addon import (  # noqa: E402
    FtrackAddon,
    FTRACK_ADDON_DIR,

    resolve_ftrack_url,
)

__all__ = (
    "__version__",

    "FtrackAddon",
    "FTRACK_ADDON_DIR",

    "resolve_ftrack_url",
)

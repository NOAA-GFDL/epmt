"""
EPMT settings module - loads default settings and user-specific overrides.
"""
# load defaults
from epmt.epmt_default_settings import *

# now load the user-specific settings.py so they override the defaults
# if you want your own configurations, put it in settings.py, not here
from epmt.settings import *

from epmt.epmt_default_settings import _resolve_install_prefix
import epmt.settings as _user_settings

_user_install_prefix = vars(_user_settings).get("install_prefix")
del install_prefix
__all__ = [name for name in globals() if not name.startswith("_")] + ["install_prefix"]


def _install_prefix_source():
    if "install_prefix" in globals():
        return "runtime override"
    return _resolve_install_prefix(_user_install_prefix)[1]


def __getattr__(name):
    if name == "install_prefix":
        return _resolve_install_prefix(_user_install_prefix)[0]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

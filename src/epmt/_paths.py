"""Package paths shared by configuration and library code."""

from os.path import abspath, dirname


def get_install_root():
    """Return the directory containing the installed epmt package."""
    return dirname(abspath(__file__))

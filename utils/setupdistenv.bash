#!/bin/bash
# this script for by-hand usage within container, to be sourced.
# this is targeted at those developing EPMT

echo 2 > /proc/sys/kernel/perf_event_paranoid
# Run from the repository root after installing the Python package.
install_root=$(python3 -c 'from epmt.epmtlib import get_install_root; print(get_install_root())')
cp -fv preset_settings/settings_test_pg_container.py "${install_root}/settings.py"
ls preset_settings/settings_test_pg_container.py
ls "${install_root}/settings.py"
export PATH=$PATH:/usr/local/bin:/usr/local/libexec

echo "" && echo "------ epmt -v check ------" && epmt -v check

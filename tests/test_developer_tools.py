"""Regression tests for checkout-only developer commands."""

import os
from pathlib import Path
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("command", [
    "run_unit_tests",
    "run_integration_tests",
    "run_test failing_suite",
    "run_all_tests",
])
def test_runner_reports_failed_suites(command):
    script = f"""
        source ./runtests >/dev/null
        epmt_preflight() {{ :; }}
        failing_suite() {{ return 1; }}
        _UNIT_SUITES=(failing_suite)
        _INTEGRATION_SUITES=(failing_suite)
        run_lint() {{ :; }}
        run_coverage_report() {{ :; }}
        {command}
    """
    result = subprocess.run(
        ["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 1, result.stdout + result.stderr


def test_runner_stops_on_failed_preflight():
    script = """
        source ./runtests >/dev/null
        epmt_preflight() { return 1; }
        unexpected_suite() { echo 'unexpected suite'; }
        _UNIT_SUITES=(unexpected_suite)
        run_unit_tests
    """
    result = subprocess.run(
        ["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, check=False,
    )
    assert result.returncode == 1
    assert "unexpected suite" not in result.stdout


def test_runner_suite_paths_exist():
    script = """
        source ./runtests >/dev/null
        _epmt_run_suite() { printf '%s\\n' "$1"; }
        _epmt_run_integration() { printf '%s\\n' "$1"; }
        for suite in "${_UNIT_SUITES[@]}" "${_INTEGRATION_SUITES[@]}"; do
            "$suite"
        done
    """
    result = subprocess.run(
        ["bash", "-c", script], cwd=ROOT, capture_output=True, text=True, check=True,
    )
    assert all((ROOT / path).is_file() for path in result.stdout.splitlines())


def test_make_lint_uses_repository_configuration(tmp_path):
    python = tmp_path / "python3"
    python.write_text('#!/bin/bash\nprintf "%s\\n" "$PWD" "$@" > "$TOOL_LOG"\n')
    python.chmod(0o755)
    log = tmp_path / "arguments"
    environment = dict(os.environ, PATH=str(tmp_path) + os.pathsep + os.environ["PATH"],
                       TOOL_LOG=str(log))
    subprocess.run(["make", "lint"], cwd=ROOT, env=environment, check=True, capture_output=True)
    directory, *arguments = log.read_text().splitlines()
    assert Path(directory) == ROOT
    assert arguments[arguments.index("--rcfile") + 1] == "pylintrc"
    assert (ROOT / arguments[-1]).is_dir()


def test_make_check_preserves_environment_and_failure(tmp_path):
    epmt = tmp_path / "epmt"
    epmt.write_text('#!/bin/bash\nprintf "%s" "$CONDA_PREFIX" > "$TOOL_LOG"\nexit 7\n')
    epmt.chmod(0o755)
    log = tmp_path / "prefix"
    environment = dict(os.environ, PATH=str(tmp_path) + os.pathsep + os.environ["PATH"],
                       TOOL_LOG=str(log), CONDA_PREFIX=str(tmp_path / "conda"))
    result = subprocess.run(
        ["make", "check-epmt-check"], cwd=ROOT, env=environment,
        capture_output=True, text=True, check=False,
    )
    assert result.returncode != 0
    assert log.read_text() == environment["CONDA_PREFIX"]

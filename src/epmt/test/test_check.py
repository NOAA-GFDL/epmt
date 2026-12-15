"""
Tests for epmt_check verify functions.

Verifier tests assert their environment-specific results. Capability-report
tests check that unavailable features are explained without failing the command.
"""

import os
import sys
from argparse import Namespace
from io import StringIO
from logging import DEBUG, INFO, StreamHandler, getLogger
import pytest

import epmt.epmt_cmds as commands
import epmt.epmt_settings as settings
from epmt.orm import setup_db
from epmt.epmt_cmds import ( verify_db_params, verify_install_prefix, verify_epmt_output_prefix, verify_perf,
                             verify_papiex_options, verify_stage_command, verify_papiex, epmt_check )



def _papiex_libs_present():
    """Return True if the papiex shared libs are installed under settings.install_prefix."""
    return all(
        os.path.exists(settings.install_prefix + lib)
        for lib in ["/lib/libpapiex.so", "/lib/libmonitor.so"]
    )


@pytest.fixture(autouse=True, scope="module")
def init_db():
    """Initialize the in-memory database once for all tests in this module."""
    setup_db(settings)


def test_verify_db_params():
    """Check that the test database can be initialized."""
    assert verify_db_params()


def test_verify_install_prefix():
    """Require the papiex and monitor libraries on a configured CI host."""
    assert verify_install_prefix()


def test_verify_install_prefix_reports_source(monkeypatch, tmp_path, capsys):
    """Show a runtime prefix override and reject a missing monitor library."""
    lib_dir = tmp_path / 'lib'
    lib_dir.mkdir()
    for lib in ('libpapiex.so', 'libmonitor.so'):
        (lib_dir / lib).touch()
    monkeypatch.setitem(settings.__dict__, 'install_prefix', str(tmp_path))
    assert verify_install_prefix()
    assert 'runtime override' in capsys.readouterr().out
    (lib_dir / 'libmonitor.so').unlink()
    assert not verify_install_prefix()


def test_verify_install_prefix_conda_source(monkeypatch, tmp_path, capsys):
    """Report a Conda prefix when no explicit or packaged prefix is available."""
    lib_dir = tmp_path / 'lib'
    lib_dir.mkdir()
    for lib in ('libpapiex.so', 'libmonitor.so'):
        (lib_dir / lib).touch()
    monkeypatch.delenv('EPMT_INSTALL_PREFIX', raising=False)
    monkeypatch.setenv('CONDA_PREFIX', str(tmp_path))
    monkeypatch.setitem(sys.modules, 'papiex', None)
    monkeypatch.setattr(settings, '_user_install_prefix', None)
    assert verify_install_prefix()
    assert 'conda prefix' in capsys.readouterr().out


def test_verify_epmt_output_prefix():
    """Verify that the configured EPMT output location is usable."""
    assert verify_epmt_output_prefix()


def test_verify_perf():
    """Check the Linux kernel's perf access setting on the CI host."""
    assert verify_perf()


def test_verify_papiex_options():
    """Verify event options when hardware performance counters are available."""
    # verify_papiex_options checks that PAPI's perf_event component is active
    # and that configured events can be resolved via papi_command_line.
    # This requires hardware counter access via perf_event_open(), which is
    # restricted in VM/container environments (e.g. GitHub Actions VMs) even
    # with --privileged and perf_event_paranoid=2.  On bare-metal HPC (PPAN),
    # this check passes.  Because the result depends on the hypervisor rather
    # than the software installation, we accept either True or False here.
    # epmt_check reports this result as a capability, not a command failure.
    result = verify_papiex_options()
    if not result:
        pytest.xfail(
            reason = "verify_papiex_options checks that PAPI's perf_event component is active"
            "and that configured events can be resolved via papi_command_line. This requires hardware "
            "counter access via perf_event_open(), which is restricted in VM/container environments, "
            "even with --privileged and perf_even_paranoid=2."
            )
    assert result


def test_verify_stage_command():
    """Check that the configured staging command can copy a file."""
    assert verify_stage_command()


def test_verify_papiex(monkeypatch):
    """Check that a sample job produces process-monitoring output."""
    monkeypatch.setenv('SLURM_JOB_ID', '1')
    assert verify_papiex()


def test_epmt_check(monkeypatch):
    """Check that the overall command completes on the test host."""
    monkeypatch.setenv('SLURM_JOB_ID', '1')
    assert epmt_check()


CAPABILITY_CHECKS = (
    'verify_db_params', 'verify_install_prefix', 'verify_epmt_output_prefix',
    'verify_perf', 'verify_papiex_options', 'verify_stage_command', 'verify_papiex',
)


def _mock_capabilities(monkeypatch, available):
    calls = []
    for name in CAPABILITY_CHECKS:
        def verify(name=name):
            calls.append(name)
            print(f"technical {name}")
            commands.logger.warning("diagnostic %s", name)
            return name in available
        verify.__name__ = name
        monkeypatch.setattr(commands, name, verify)
    return calls


@pytest.fixture
def capability_logs(monkeypatch):
    """Capture package diagnostics while restoring the previous logging level afterward."""
    package_logger = getLogger('epmt')
    stream = StringIO()
    level = package_logger.level
    monkeypatch.setattr(package_logger, 'handlers', [StreamHandler(stream)])
    monkeypatch.setattr(package_logger, 'propagate', False)
    package_logger.setLevel(INFO)
    try:
        yield package_logger, stream
    finally:
        package_logger.setLevel(level)


class TestCheckCapabilities:
    """Exercise the capability summary and diagnostic logging."""
    @pytest.mark.parametrize('available', [
        (),
        ('verify_db_params',),
        tuple(check for check in CAPABILITY_CHECKS
              if check not in ('verify_perf', 'verify_papiex_options')),
        CAPABILITY_CHECKS,
    ])
    def test_capability_report(self, monkeypatch, capsys, capability_logs, available):
        calls = _mock_capabilities(monkeypatch, available)
        assert commands.epmt_check()
        output = capsys.readouterr()
        assert "EPMT installation capabilities:" in output.out
        assert "Database access: " + (
            "available" if 'verify_db_params' in available else "unavailable") in output.out
        assert "Process/thread data collection: " + (
            "available" if 'verify_papiex' in available else "unavailable") in output.out
        assert "epmt -vv check" in output.out
        assert "technical verify_" not in output.out + output.err
        assert not capability_logs[1].getvalue()
        assert ('verify_papiex' in calls) == (
            'verify_install_prefix' in available and 'verify_epmt_output_prefix' in available)

    def test_technical_diagnostics(self, monkeypatch, capsys, capability_logs):
        _mock_capabilities(monkeypatch, CAPABILITY_CHECKS)
        capability_logs[0].setLevel(DEBUG)
        assert commands.epmt_check()
        assert "CHECKING verify_db_params()" in capability_logs[1].getvalue()
        assert "technical verify_db_params" in capability_logs[1].getvalue()
        assert "diagnostic verify_db_params" in capability_logs[1].getvalue()
        assert "EPMT installation capabilities:" in capsys.readouterr().out

    @pytest.mark.usefixtures('capability_logs')
    def test_os_error_is_a_capability_limit(self, monkeypatch, capsys):
        """Report an inaccessible stage destination without aborting the check."""
        _mock_capabilities(monkeypatch, CAPABILITY_CHECKS)
        def unavailable():
            raise PermissionError("stage destination is not writable")
        monkeypatch.setattr(commands, 'verify_stage_command', unavailable)
        assert commands.epmt_check()
        assert "Job staging: unavailable" in capsys.readouterr().out

    def test_database_connection_failure_is_a_capability_limit(
            self, monkeypatch, capsys, capability_logs):
        from sqlalchemy.exc import OperationalError

        real_verify_db_params = commands.verify_db_params
        calls = _mock_capabilities(monkeypatch, CAPABILITY_CHECKS)
        monkeypatch.setattr(commands, 'verify_db_params', real_verify_db_params)

        def unavailable(_settings):
            raise OperationalError(
                None, None, ConnectionError("database unavailable"))

        monkeypatch.setattr('epmt.orm.setup_db', unavailable)
        monkeypatch.setattr(
            commands, 'epmt_logging_init', lambda *args, **kwargs: None)
        monkeypatch.setattr(commands, 'init_settings', lambda _settings: None)
        monkeypatch.setenv('SLURM_JOB_ID', 'test-check')
        handlers = capability_logs[0].handlers[:]

        assert commands.epmt_entrypoint(
            Namespace(command='check', verbose=0)) == 0

        output = capsys.readouterr()
        assert "Database access: unavailable" in output.out
        assert "Process/thread data collection: available" in output.out
        assert calls == list(CAPABILITY_CHECKS[1:])
        assert capability_logs[0].handlers == handlers
        assert not capability_logs[1].getvalue()

    def test_unexpected_error_propagates(self, monkeypatch, capability_logs):
        def broken():
            raise RuntimeError("unexpected verifier bug")
        monkeypatch.setattr(commands, 'verify_db_params', broken)
        handlers = capability_logs[0].handlers[:]
        with pytest.raises(RuntimeError, match="unexpected verifier bug"):
            commands.epmt_check()
        assert capability_logs[0].handlers == handlers

    @pytest.mark.usefixtures('capability_logs')
    def test_cli_status_with_no_capabilities(self, monkeypatch):
        """Return a successful CLI status even when no capabilities are available."""
        _mock_capabilities(monkeypatch, ())
        monkeypatch.setattr(commands, 'epmt_logging_init', lambda *args, **kwargs: None)
        monkeypatch.setattr(commands, 'init_settings', lambda _settings: None)
        monkeypatch.setenv('SLURM_JOB_ID', 'test-check')
        assert commands.epmt_entrypoint(Namespace(command='check', verbose=0)) == 0

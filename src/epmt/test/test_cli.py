"""Tests for the EPMT command-line interface."""

import unittest
from io import StringIO
from unittest.mock import patch

from epmt import cli


class TestRemovedCommands(unittest.TestCase):
    """The CLI must not advertise or accept removed commands."""

    def test_help_omits_removed_commands(self):
        """Help must not offer notebook or dashboard launching."""
        with patch.object(cli, 'argv', ['epmt', '--help']), \
                patch('sys.argv', ['epmt', '--help']), \
                patch('sys.stdout', new_callable=StringIO) as stdout:
            with self.assertRaises(SystemExit) as caught:
                cli.main()
        self.assertEqual(caught.exception.code, 0)
        self.assertNotRegex(stdout.getvalue(), r'(?m)^\s+(notebook|gui)\s')

    def test_removed_commands_are_rejected(self):
        """Reject notebook and GUI invocations before dispatch."""
        for args in (['notebook'], ['notebook', 'kernel'],
                     ['notebook', '--', '--ip', '0.0.0.0'], ['gui'], ['gui', '--help']):
            with self.subTest(args=args), \
                    patch.object(cli, 'argv', ['epmt'] + args), \
                    patch('sys.argv', ['epmt'] + args), \
                    patch.object(cli, 'stderr', new_callable=StringIO) as stderr, \
                    patch('sys.stdout', new_callable=StringIO), \
                    patch.object(cli, 'epmt_entrypoint') as entrypoint:
                with self.assertRaises(SystemExit) as caught:
                    cli.main()
                self.assertEqual(caught.exception.code, 2)
                self.assertIn(f"invalid choice: '{args[0]}'", stderr.getvalue())
                entrypoint.assert_not_called()

"""Tests for the EPMT command-line interface."""

import unittest
from io import StringIO
from unittest.mock import patch

from epmt import cli


class TestNotebookRemoval(unittest.TestCase):
    """The CLI must not advertise or accept the removed notebook command."""

    def test_help_omits_notebook(self):
        """Help must not offer notebook launching."""
        with patch.object(cli, 'argv', ['epmt', '--help']), \
                patch('sys.argv', ['epmt', '--help']), \
                patch('sys.stdout', new_callable=StringIO) as stdout:
            with self.assertRaises(SystemExit) as caught:
                cli.main()
        self.assertEqual(caught.exception.code, 0)
        self.assertNotIn('notebook', stdout.getvalue())

    def test_notebook_is_rejected(self):
        """Reject server, kernel, and argument-forwarding invocations."""
        for args in (['notebook'], ['notebook', 'kernel'],
                     ['notebook', '--', '--ip', '0.0.0.0']):
            with self.subTest(args=args), \
                    patch.object(cli, 'argv', ['epmt'] + args), \
                    patch('sys.argv', ['epmt'] + args), \
                    patch.object(cli, 'stderr', new_callable=StringIO) as stderr, \
                    patch('sys.stdout', new_callable=StringIO), \
                    patch.object(cli, 'epmt_entrypoint') as entrypoint:
                with self.assertRaises(SystemExit) as caught:
                    cli.main()
                self.assertEqual(caught.exception.code, 2)
                self.assertIn("invalid choice: 'notebook'", stderr.getvalue())
                entrypoint.assert_not_called()

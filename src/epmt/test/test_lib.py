"""Tests for utility functions shared by the EPMT CLI and query API."""

import unittest
import logging
from io import BytesIO, StringIO
from pathlib import Path
from subprocess import run
from sys import executable
from tempfile import TemporaryDirectory
from unittest.mock import patch

import sqlite3
import pandas as pd
import numpy as np

from epmt.epmtlib import ( dict_filter, merge_intervals,
                           encode2ints, decode2strings,
                           dframe_encode_features, dframe_decode_features,
                           hash_strings, get_install_root, csv_probe_format )

class EPMTLib(unittest.TestCase):
    """Cover metadata helpers, feature encoding, and logging utilities."""

    def test_csv_probe_path(self):
        """Read a comma-separated header from a filename."""
        with TemporaryDirectory() as directory:
            path = Path(directory) / 'metrics.csv'
            path.write_bytes(b'host,args\nnode,sleep\n')
            self.assertEqual(csv_probe_format(str(path)), ('1', ['host', 'args']))
            path.write_bytes(b'not delimited\n')
            with self.assertRaisesRegex(ValueError, 'metrics.csv'):
                csv_probe_format(str(path))

    def test_csv_probe_stream(self):
        """Read a tab-separated header and rewind the caller's stream."""
        with BytesIO(b'host\targs\nnode\tsleep\n') as stream:
            self.assertEqual(csv_probe_format(stream), ('2', ['host', 'args']))
            self.assertEqual(stream.tell(), 0)

    def test_sqlite_json_support(self):
        """Check that the test runtime has a recent enough SQLite version."""
        self.assertTrue(
            sqlite3.sqlite_version_info > (
                3,
                9),
            f'SQLite version {sqlite3.sqlite_version} is too old and does not have JSON1 extensions. '
            'You need version 3.9 or later (with JSON1 extensions enabled)')

    def test_dict_filter(self):
        """Filter named and private keys without modifying the input."""
        d = {'abc': 10, 'def': 20, '_ghi': 30, 'LS_COLORS': 'xyz'}
        cloned_d = d.copy()
        pruned_d = dict_filter(d, ['LS_COLORS'])
        self.assertEqual(d, cloned_d)
        self.assertEqual(pruned_d, {'abc': 10, 'def': 20})
        pruned_d2 = dict_filter(d, ['LS_COLORS'], remove_underscores=False)
        self.assertEqual(pruned_d2, {'abc': 10, 'def': 20, '_ghi': 30})

    def test_merge_intervals(self):
        """Collapse overlapping intervals and retain disjoint ones."""
        merged = merge_intervals(
            [[-25, -14], [-21, -16], [-20, -15], [-10, -7], [-8, -5], [-6, -3], [2, 4],
             [2, 3], [3, 6], [12, 15], [13, 18], [14, 17], [22, 27], [25, 30], [26, 29]])
        self.assertEqual(merged, [[-25, -14], [-10, -3], [2, 6], [12, 18], [22, 30]])

    def test_encode_decode(self):
        """Round-trip encoded strings, including an empty string."""
        v = ['ABC', 'ABC', 'DEF', '', 'abcd']
        x = encode2ints(v)
        self.assertEqual(x, [4407873, 4407873, 4605252, 0, 1684234849])
        self.assertEqual(decode2strings(x), v)

    def test_encode_decode_dframe(self):
        """Round-trip string columns while preserving the original dataframe."""
        df = pd.DataFrame([['hello', 1, 2, 'My Name'],
                           ['def', 2, 100, "Your Name"],
                           ['', 0, 45, "No name"]],
                          columns=['A', 'B', 'C', 'D'])
        (encdf, encfeat) = dframe_encode_features(df, reversible=True)
        self.assertEqual(set(encfeat), {'D', 'A'})
        self.assertFalse(encdf.equals(df))
        (decdf, decfeat) = dframe_decode_features(encdf, encfeat)
        self.assertEqual(set(decfeat), {'D', 'A'})
        self.assertTrue(decdf.equals(df))

    def test_hash_strings(self):
        """Map repeated strings to the same integer hash."""
        int_vec = hash_strings(['ABC', 'ABC', "ABC", 'DEF'])
        self.assertTrue(int_vec[0] == int_vec[1] == int_vec[2])
        self.assertEqual(np.array(int_vec).dtype, np.dtype('int64'))

    def test_hash_strings_encode_dframe(self):
        """Hash text columns without changing the numeric columns to strings."""
        _s = 'hello'
        df = pd.DataFrame([[_s, 1, 2, 'My Name'],
                           [_s, 2, 100, "Your Name"],
                           ['', 0, 45, "No name"]],
                          columns=['A', 'B', 'C', 'D'])
        (encdf, encfeat) = dframe_encode_features(df)
        self.assertEqual(set(encfeat), {'D', 'A'})
        self.assertFalse(encdf.equals(df))
        self.assertEqual(encdf['A'].dtype, np.dtype('int64'))
        self.assertEqual(encdf['D'].dtype, np.dtype('int64'))
        self.assertTrue(encdf['A'][0] == encdf['A'][1])

    def test_install_root(self):
        """Resolve the installed package path relative to the test module."""
        install_root = get_install_root()
        self.assertTrue(install_root)
        self.assertEqual(install_root + '/test', __file__.rsplit('/', 1)[0])

    def test_install_root_in_epmt_named_prefix(self):
        """Resolve the package root when a parent directory is also named epmt."""
        with patch('epmt._paths.__file__', '/opt/epmt/epmt/_paths.py'):
            self.assertEqual(get_install_root(), '/opt/epmt/epmt')

    def test_settings_load_without_epmtlib(self):
        """A fresh settings import does not load the general-purpose library."""
        run([executable, '-c',
             "import sys; import epmt.epmt_settings; assert 'epmt.epmtlib' not in sys.modules"],
            check=True)

    def test_logfn(self):
        """Capture a decorated function's call in the package logger."""
        from epmt.epmtlib import logfn, epmt_logging_init

        # enable debug logging and,
        # remove all handlers and add our StringIO handler
        epmt_logging_init(2)
        epmt_logger = logging.getLogger('epmt')

        # this removes the existing handlers
        for handler in epmt_logger.handlers[:]:
            epmt_logger.removeHandler(handler)

        log_stream = StringIO()
        stream_handler = logging.StreamHandler(log_stream)
        stream_formatter = logging.Formatter("%(levelname)7.7s: %(name)s: %(message)s")
        stream_handler.setFormatter(stream_formatter)
        epmt_logger.addHandler(stream_handler)

        @logfn
        def double(x):
            return x * 2

        # call our function
        y = double(25)

        # remove the StringIO handler
        epmt_logger.removeHandler(stream_handler)

        # restore logging to sanity
        epmt_logging_init(0)

        # grab the logging output and parse it for what we expect
        s = log_stream.getvalue()
        self.assertEqual(y, 50)
        self.assertIn('DEBUG: epmt.test.test_lib: double(25)', s)


if __name__ == '__main__':
    unittest.main()

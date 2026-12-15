'''
tests for epmt.epmt_settings, epmt.epmt_default_settings
'''

import unittest
import os
from os import path
from types import SimpleNamespace
from unittest.mock import patch

from epmt.epmtlib import get_install_root

install_root = get_install_root()


class EPMTSettings(unittest.TestCase):
    """Verify the load order and validation of default and site settings."""

    def test_default_settings(self):
        try:
            import epmt.epmt_default_settings as defaults
            self.assertTrue(defaults is not None, "import of epmt_default_settings yielded None")
        except BaseException:
            self.fail("default settings import failed")
        self.assertEqual(defaults.orm, 'sqlalchemy')
        # default settings shouldn't have db_params set.
        # with self.assertRaises(AttributeError):
        #     defaults.db_params # pylint: disable=no-member
        # default settings uses in-memory sqlite
        self.assertEqual(defaults.db_params, {'url': 'sqlite:///:memory:', 'echo': False})

    def test_epmt_settings(self):
        self.assertTrue(path.exists(install_root + '/settings.py') and
                        (path.getsize(install_root + '/settings.py') > 0))
        try:
            import epmt.epmt_settings as settings
            assert settings is not None
        except BaseException:
            self.fail("could not load epmt_settings as settings")

    def test_settings_overrides_defaults(self):

        import epmt.epmt_default_settings as defaults
        default_vars = {k: v for k, v in vars(defaults).items() if not k.startswith('_')}

        import epmt.settings as later_settings
        later_vars = {k: v for k, v in vars(later_settings).items() if not k.startswith('_')}

        import epmt.epmt_settings as settings
        settings_vars = {k: v for k, v in vars(settings).items() if not k.startswith('_')}
        settings_vars['install_prefix'] = settings.install_prefix

        # Hack for the extra functions in the module. I'm confused yet I wrote this. -Pjm
        # for n in ['basicConfig','getLogger','exit','ERROR']:
        # for n in ['basicConfig','getLogger','ERROR', 'epmt', 'logger', 'sys']:
        # for n in ['sys']:
        #    del settings_vars[n]

        # the settings module keys are a union of the defaults and the later settings
        self.assertEqual(set(default_vars) | set(later_vars),
                         set(settings_vars))

        # the values of the later settings take precedence over defaults
        for k in later_vars.keys():
            if k.startswith('_'):
                continue  # skip keys like __name__, __loader__
            if k == 'epmt_settings_kind':
                continue  # empty/null v 'user'
            self.assertEqual(settings_vars[k], later_vars[k], k)

        # for the keys in defaults but not in 'later', the settings will use the defaults
        for k in default_vars.keys():
            if k in later_vars:
                continue  # overwritten, so shouldn't be equal
            if k == 'epmt_settings_kind':
                continue  # empty/null v 'default'
            if k == 'install_prefix':
                continue  # resolved lazily from the environment or papiex package
            # print('\n')
            # print(f'k = {k}')
            if k == 'path':
                continue
                # print(settings_vars[k])
                # print(default_vars[k])
            self.assertEqual(settings_vars[k], default_vars[k], k)

    def test_install_prefix_resolution(self):
        from epmt.epmt_default_settings import _resolve_install_prefix, install_prefix

        with patch.dict('os.environ', {}, clear=True), patch.dict('sys.modules', {'papiex': None}):
            self.assertEqual(_resolve_install_prefix(), (install_prefix, 'legacy'))
            with patch.dict('os.environ', {'CONDA_PREFIX': '/conda'}):
                self.assertEqual(_resolve_install_prefix(), ('/conda', 'conda prefix'))
                papiex = SimpleNamespace(lib_dir=lambda: path.join('/wheel', 'lib'))
                with patch.dict('sys.modules', {'papiex': papiex}):
                    self.assertEqual(_resolve_install_prefix(), ('/wheel', 'papiex package'))
                    self.assertEqual(_resolve_install_prefix('/user'), ('/user', 'settings.py override'))
                    with patch.dict('os.environ', {'EPMT_INSTALL_PREFIX': '/env'}):
                        self.assertEqual(_resolve_install_prefix('/user'), ('/env', 'environment override'))

    def test_install_prefix_resolution_is_lazy(self):
        import epmt.epmt_settings as settings

        with patch.object(settings, '_resolve_install_prefix', return_value=('/lazy', 'legacy')) as resolve:
            self.assertEqual(settings.install_prefix, '/lazy')
            resolve.assert_called_once()

    def test_explicit_prefix_does_not_import_papiex(self):
        from epmt.epmt_default_settings import _resolve_install_prefix

        with patch.dict(os.environ, {}, clear=True), patch('importlib.import_module') as import_module:
            self.assertEqual(_resolve_install_prefix('/user'), ('/user', 'settings.py override'))
            with patch.dict(os.environ, {'EPMT_INSTALL_PREFIX': '/env'}):
                self.assertEqual(_resolve_install_prefix('/user'), ('/env', 'environment override'))
            import_module.assert_not_called()

    def test_install_prefix_star_import(self):
        import epmt.epmt_settings as settings

        namespace = {}
        exec('from epmt.epmt_settings import *', namespace)  # pylint: disable=exec-used
        self.assertEqual(namespace['install_prefix'], settings.install_prefix)


if __name__ == '__main__':
    unittest.main()

from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import build_profile
import graph_compare

ROOT = Path(__file__).resolve().parents[4]
SCRIPT = ROOT / '.github/scripts/build_profile.py'
PROFILES = ROOT / 'ydb/ci/build_profiles.yaml'


class BuildProfilesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'profiles.yaml'
        self.patch = patch.object(build_profile, 'PROFILE_PATH', self.path)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def test_fallback_for_missing_file_or_name(self):
        fallback = {'ci-tests': ['--build=relwithdebinfo', '-DCFLAGS=-one -two']}
        with patch.object(build_profile, 'load_ci_profiles', return_value=fallback):
            for contents in (None, 'other: [--build=debug]'):
                if contents is not None:
                    self.path.write_text(contents)
                self.assertEqual(build_profile.resolve_profile('ci-tests')['args'], fallback['ci-tests'])

    def test_invalid_profiles_do_not_use_fallback(self):
        with patch.object(build_profile, 'load_ci_profiles') as fallback:
            for contents in ('ci-tests: [', 'ci-tests: [false]', 'ci-tests: {build_type: debug}'):
                self.path.write_text(contents)
                with self.assertRaises((ValueError, yaml.YAMLError)):
                    build_profile.resolve_profile('ci-tests')
            fallback.assert_not_called()

    def test_reproduction_omits_runner_blacklist(self):
        flags = ['--build=release', '-DHARDENING=yes', '-DHARDENING=no', '-DCFLAGS=one two']
        for blacklist in [
            ['--test-blacklist-path', '/runner/temp/blacklist.yaml'],
            ['--test-blacklist-path=/runner/temp/blacklist.yaml'],
        ]:
            with self.subTest(blacklist=blacklist):
                self.assertEqual(
                    shlex.split(build_profile.portable_reproduction_args(flags + blacklist + ['--thinlto'])),
                    flags + ['--thinlto'],
                )

    def test_reproduction_preserves_all_profile_definitions(self):
        profile = ['--build=release', '-DALLOCATOR=MIM', '-DHARDENING=yes', '-DCFLAGS=-one -two']
        overrides = ['-D', 'HARDENING=no', '--test-env', 'TOKEN=secret', '-DSECRET=hidden']
        self.assertEqual(
            shlex.split(build_profile.portable_reproduction_args(overrides, profile)),
            profile + ['-DHARDENING=no'],
        )

    def test_reproduction_overrides_profile_definitions(self):
        profile = ['--build=release', '-DDEFAULT_ALLOCATOR=MIM']
        for overrides, expected in [
            (['-DDEFAULT_ALLOCATOR=SYSTEM'], ['-DDEFAULT_ALLOCATOR=SYSTEM']),
            (['-D', 'DEFAULT_ALLOCATOR=SYSTEM'], ['-DDEFAULT_ALLOCATOR=SYSTEM']),
            (['-D', 'DEFAULT_ALLOCATOR'], ['-DDEFAULT_ALLOCATOR']),
            (['-DDEFAULT_ALLOCATOR=SYSTEM', '-DDEFAULT_ALLOCATOR=MIM'],
             ['-DDEFAULT_ALLOCATOR=SYSTEM', '-DDEFAULT_ALLOCATOR=MIM']),
        ]:
            with self.subTest(overrides=overrides):
                self.assertEqual(
                    shlex.split(build_profile.portable_reproduction_args(
                        overrides + ['-DOTHER_TOKEN=secret', '--test-env=TOKEN=secret'], profile)),
                    profile + expected,
                )

    def test_reproduction_definition_forms_and_order(self):
        args = ['-DHARDENING=yes', '-D', 'HARDENING=no',
                '-D', 'CFLAGS=-one -two', '-DCFLAGS=-three',
                '-D', 'DEBUGINFO_LINES_ONLY', '-D', 'SECRET=hidden']
        self.assertEqual(shlex.split(build_profile.portable_reproduction_args(args)),
                         ['-DHARDENING=yes', '-DHARDENING=no', '-DCFLAGS=-one -two',
                          '-DCFLAGS=-three', '-DDEBUGINFO_LINES_ONLY'])
        self.assertEqual(build_profile.portable_reproduction_args(['-D']), '')

    def test_reproduction_value_option_forms(self):
        args = ['--build=release', '--build', 'debug', '--sanitize=address',
                '--sanitize', 'thread', '--thinlto', '--no-thinlto']
        self.assertEqual(shlex.split(build_profile.portable_reproduction_args(args)), args)

    def test_public_reproduction_excludes_environment_and_filters(self):
        args = ['--test-env', 'TOKEN=secret', '--test-env=OTHER=secret',
                '--test-filter', 'Suite::*', '-FCase::*', '--test-filter=Other::*',
                '-DSECRET=secret', '--build', 'release', '--sanitize=address', '-DHARDENING=no']
        self.assertEqual(shlex.split(build_profile.portable_reproduction_args(args)),
                         ['--build', 'release', '--sanitize=address', '-DHARDENING=no'])

    def test_workflow_profiles_resolve_through_cli(self):
        names = ('release', 'ci-tests', 'ci-tests-asan', 'ci-tests-tsan', 'ci-tests-msan',
                 'dev-cache-warm-debug', 'dev-cache-warm-relwithdebinfo')
        for name in names:
            with self.subTest(name=name):
                output = Path(self.tmp.name) / name
                subprocess.run([sys.executable, str(SCRIPT), name, '--output-dir', str(output)],
                               cwd=ROOT, check=True)
                self.assertEqual((output / 'args').read_text().splitlines(),
                                 yaml.safe_load(PROFILES.read_text())[name])

    def test_graph_command_preserves_user_overrides(self):
        profiles = {'release': {'build_type': 'release', 'definition_flags': {'HARDENING': 'yes'}}}
        with patch.object(graph_compare, 'load_profiles', return_value=profiles), patch.object(
            graph_compare, 'resolve_profile', return_value={'args': ['--build=release', '-DHARDENING=yes']}
        ), patch.object(graph_compare, 'exec') as execute:
            graph_compare.main('./ya make -DHARDENING=no', 'graph.json', 'context.json', 'base', 'head', 'release')
        for call in (execute.call_args_list[1], execute.call_args_list[3]):
            args = call.args[0]
            self.assertLess(args.index('-DHARDENING=yes'), args.index('-DHARDENING=no'))

if __name__ == '__main__':
    unittest.main()

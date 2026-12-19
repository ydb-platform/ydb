from pathlib import Path
import shlex
import tempfile
import unittest
from ydb.ci.build_profiles import build_profiles


class BuildProfilesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'build_profiles.py'

    def test_fallback_for_missing_file_or_name(self):
        expected = list(build_profiles.get_profile('ci-tests')['args'])
        self.assertEqual(build_profiles.resolve_build('ci-tests', source_path=self.path)['args'], expected)
        self.path.write_text('def get_profile(name): return None')
        self.assertEqual(build_profiles.resolve_build('ci-tests', source_path=self.path)['args'], expected)

    def test_invalid_profiles_do_not_use_fallback(self):
        for contents, error in (
            ('def get_profile(', SyntaxError),
            ('PROFILES = {}', KeyError),
            ('def get_profile(name): return [False]', ValueError),
        ):
            self.path.write_text(contents)
            with self.assertRaises(error):
                build_profiles.resolve_build('ci-tests', source_path=self.path)

    def test_source_profile_and_extra_args(self):
        self.path.write_text('def get_profile(name): return ("--sanitize=thread", "-DCFLAGS=-foo -bar")')
        extra_args = ["--sanitize", "address", "-DCFLAGS=-baz -qux"]
        resolved = build_profiles.resolve_build("ci-tests", source_path=self.path, extra_args=extra_args)
        self.assertEqual(resolved["args"], ["--sanitize=thread", "-DCFLAGS=-foo -bar", *extra_args])
        self.assertEqual(resolved["sanitize"], "address")

    def test_reproduction_omits_runner_blacklist(self):
        flags = ['--build=release', '-DHARDENING=yes', '-DHARDENING=no', '-DCFLAGS=one two']
        for blacklist in [
            ['--test-blacklist-path', '/runner/temp/blacklist.yaml'],
            ['--test-blacklist-path=/runner/temp/blacklist.yaml'],
        ]:
            with self.subTest(blacklist=blacklist):
                self.assertEqual(
                    shlex.split(build_profiles.portable_reproduction_args(flags + blacklist + ['--thinlto'])),
                    flags + ['--thinlto'],
                )

    def test_reproduction_preserves_all_profile_definitions(self):
        profile = ['--build=release', '-DALLOCATOR=MIM', '-DHARDENING=yes', '-DCFLAGS=-one -two']
        overrides = ['-D', 'HARDENING=no', '--test-env', 'TOKEN=secret', '-DSECRET=hidden']
        self.assertEqual(
            shlex.split(build_profiles.portable_reproduction_args(overrides, profile)),
            profile + ['-DHARDENING=no'],
        )

    def test_reproduction_overrides_profile_definitions(self):
        profile = ['--build=release', '-DDEFAULT_ALLOCATOR=MIM']
        for overrides, expected in [
            (['-DDEFAULT_ALLOCATOR=SYSTEM'], ['-DDEFAULT_ALLOCATOR=SYSTEM']),
            (['-D', 'DEFAULT_ALLOCATOR=SYSTEM'], ['-DDEFAULT_ALLOCATOR=SYSTEM']),
            (['-D', 'DEFAULT_ALLOCATOR'], ['-DDEFAULT_ALLOCATOR']),
            (
                ['-DDEFAULT_ALLOCATOR=SYSTEM', '-DDEFAULT_ALLOCATOR=MIM'],
                ['-DDEFAULT_ALLOCATOR=SYSTEM', '-DDEFAULT_ALLOCATOR=MIM'],
            ),
        ]:
            with self.subTest(overrides=overrides):
                self.assertEqual(
                    shlex.split(
                        build_profiles.portable_reproduction_args(
                            overrides + ['-DOTHER_TOKEN=secret', '--test-env=TOKEN=secret'], profile
                        )
                    ),
                    profile + expected,
                )

    def test_reproduction_overrides_split_profile_definition(self):
        profile = ['--build=release', '-D', 'DEFAULT_ALLOCATOR=MIM']
        overrides = ['-DDEFAULT_ALLOCATOR=SYSTEM']
        self.assertEqual(
            shlex.split(build_profiles.portable_reproduction_args(overrides, profile)),
            profile + overrides,
        )

    def test_reproduction_definition_forms_and_order(self):
        args = [
            '-DHARDENING=yes',
            '-D',
            'HARDENING=no',
            '-D',
            'CFLAGS=-one -two',
            '-DCFLAGS=-three',
            '-D',
            'DEBUGINFO_LINES_ONLY',
            '-D',
            'SECRET=hidden',
        ]
        self.assertEqual(
            shlex.split(build_profiles.portable_reproduction_args(args)),
            ['-DHARDENING=yes', '-DHARDENING=no', '-DCFLAGS=-one -two', '-DCFLAGS=-three', '-DDEBUGINFO_LINES_ONLY'],
        )
        self.assertEqual(build_profiles.portable_reproduction_args(['-D']), '')

    def test_reproduction_value_option_forms(self):
        args = [
            '--build=release',
            '--build',
            'debug',
            '--sanitize=address',
            '--sanitize',
            'thread',
            '--thinlto',
            '--no-thinlto',
        ]
        self.assertEqual(shlex.split(build_profiles.portable_reproduction_args(args)), args)

    def test_public_reproduction_excludes_environment_and_filters(self):
        args = [
            '--test-env',
            'TOKEN=secret',
            '--test-env=OTHER=secret',
            '--test-filter',
            'Suite::*',
            '-FCase::*',
            '--test-filter=Other::*',
            '-DSECRET=secret',
            '--build',
            'release',
            '--sanitize=address',
            '-DHARDENING=no',
        ]
        self.assertEqual(
            shlex.split(build_profiles.portable_reproduction_args(args)),
            ['--build', 'release', '--sanitize=address', '-DHARDENING=no'],
        )

    def test_pr_check_legacy_preset(self):
        # PR-check uses this preset for runner selection and required commit statuses.
        self.assertEqual(build_profiles.get_profile('ci-tests')['legacy_build_preset'], 'relwithdebinfo')

    def test_workflow_profiles_resolve_through_cli(self):
        names = (
            'release',
            'ci-tests',
            'ci-tests-asan',
            'ci-tests-tsan',
            'ci-tests-msan',
            'ci-coverage',
            'dev-cache-warm-debug',
            'dev-cache-warm-relwithdebinfo',
        )
        for name in names:
            with self.subTest(name=name):
                output = Path(self.tmp.name) / name
                build_profiles.main([name, "--ci-only", "--output-dir", str(output), "--", "-DCFLAGS=-a -b"])
                self.assertEqual(
                    (output / 'args').read_text().splitlines(),
                    list(build_profiles.get_profile(name)['args']) + ['-DCFLAGS=-a -b'],
                )


if __name__ == '__main__':
    unittest.main()

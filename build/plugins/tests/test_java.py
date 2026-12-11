import ntpath
import os
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

import java


def make_unit():
    unit = Mock()
    unit.get.return_value = 'project'
    unit.resolve_arc_path.side_effect = lambda path: path
    return unit


@pytest.mark.parametrize('spelling', ['relative', 'root-variable', 'typed-source'])
@pytest.mark.parametrize('relative_path', ['src/resources', 'src/resource files'])
def test_source_directory_check_uses_native_macro(monkeypatch, spelling, relative_path):
    path = {
        'relative': relative_path,
        'root-variable': '${ARCADIA_ROOT}/project/' + relative_path,
        'typed-source': '$S/project/' + relative_path,
    }[spelling]
    unit = make_unit()
    is_dir = Mock()
    monkeypatch.setattr(java.os.path, 'isdir', is_dir)

    # FILES-only declarations use the same check without requiring glob patterns.
    java._CHECK_JAVA_SRCDIR(unit, path)

    unit.oncheck_srcdir.assert_called_once_with('${ARCADIA_ROOT}/project/' + relative_path)
    unit.resolve.assert_not_called()
    unit.set_property.assert_not_called()
    unit.onsrcdir.assert_not_called()
    is_dir.assert_not_called()


@pytest.mark.parametrize('args', [('SKIP_CHECK_SRCDIR', 'resources'), ('resources', 'SKIP_CHECK_SRCDIR')])
def test_skip_source_directory_check(monkeypatch, args):
    unit = Mock()
    is_dir = Mock()
    monkeypatch.setattr(java.os.path, 'isdir', is_dir)

    java._CHECK_JAVA_SRCDIR(unit, *args)

    assert unit.mock_calls == []
    is_dir.assert_not_called()


@pytest.mark.parametrize(
    'path,resolved',
    [
        ('${ARCADIA_BUILD_ROOT}/generated', '${ARCADIA_BUILD_ROOT}/generated'),
        ('$B/generated', '$B/generated'),
        ('$UNRESOLVED', ''),
    ],
)
def test_non_source_directory_is_not_observed(monkeypatch, path, resolved):
    unit = Mock()
    unit.resolve_arc_path.return_value = resolved
    is_dir = Mock()
    monkeypatch.setattr(java.os.path, 'isdir', is_dir)

    java._CHECK_JAVA_SRCDIR(unit, path)

    unit.resolve.assert_not_called()
    unit.oncheck_srcdir.assert_not_called()
    unit.set_property.assert_not_called()
    unit.onsrcdir.assert_not_called()
    is_dir.assert_not_called()


def test_each_source_directory_check_calls_native_macro():
    unit = make_unit()

    java._CHECK_JAVA_SRCDIR(unit, 'first')
    java._CHECK_JAVA_SRCDIR(unit, 'second')

    assert unit.oncheck_srcdir.call_args_list == [
        call('${ARCADIA_ROOT}/project/first'),
        call('${ARCADIA_ROOT}/project/second'),
    ]


def test_relative_source_directory_keeps_first_argument_semantics():
    unit = make_unit()

    java._CHECK_JAVA_SRCDIR(unit, 'first', 'second')

    unit.oncheck_srcdir.assert_called_once_with('${ARCADIA_ROOT}/project/first')
    unit.resolve.assert_not_called()


@pytest.mark.parametrize(
    'path',
    [r'src\resources', '${ARCADIA_ROOT}/project/src/resources'],
)
def test_windows_source_directory_check_uses_portable_path(monkeypatch, path):
    windows_path = Mock(wraps=ntpath)
    monkeypatch.setattr(java, 'os', SimpleNamespace(path=windows_path, sep=ntpath.sep))
    unit = make_unit()

    java._CHECK_JAVA_SRCDIR(unit, path)

    unit.oncheck_srcdir.assert_called_once_with('${ARCADIA_ROOT}/project/src/resources')
    unit.resolve.assert_not_called()
    windows_path.isdir.assert_not_called()


class FakeUnit:
    def __init__(self, source_root='', **variables):
        self.source_root = source_root
        self.variables = variables

    def get(self, name):
        return self.variables.get(name, '')

    def get_subst(self, name):
        return self.variables.get(name, '')

    def set(self, assignment):
        name, value = assignment
        self.variables[name] = value

    def enabled(self, name):
        return self.variables.get(name) == 'yes'

    def resolve(self, path):
        assert path.startswith('$S/')
        return os.path.join(self.source_root, path[len('$S/') :])


@pytest.fixture
def errors(monkeypatch):
    reported = []
    monkeypatch.setattr(java.ymake, 'report_configure_error', reported.append, raising=False)
    return reported


def make_contrib(tmp_path, version):
    (tmp_path / java.NULLAWAY_CONTRIB_DIR / version).mkdir(parents=True)


def with_nullaway(**variables):
    return dict({'USE_NULLAWAY_VALUE': 'yes', 'ERROR_PRONE_VALUE': 'yes'}, **variables)


def test_epilogue_accepts_the_ladder_version(tmp_path, errors):
    make_contrib(tmp_path, '0.10.14')
    unit = FakeUnit(
        str(tmp_path),
        **with_nullaway(
            NULLAWAY_REAL_VERSION='0.10.14',
            JAVAC_OPTS='-Xep:NullAway:WARN -XepOpt:NullAway:AnnotatedPackages=example',
        ),
    )

    java._CHECK_NULLAWAY(unit)

    assert errors == []


@pytest.mark.parametrize(
    'version, flags, expected_default, expected_error',
    [
        ('0.12.15', '', '-XepOpt:NullAway:OnlyNullMarked', ''),
        ('0.13.8', '-XepOpt:NullAway:JSpecifyMode=true', '-XepOpt:NullAway:OnlyNullMarked', ''),
        ('0.12.15', '-XepOpt:NullAway:AnnotatedPackages=example', '', ''),
        ('0.10.26', '-XepOpt:NullAway:OnlyNullMarked', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-Xep:NullAway:OFF', '', ''),
        ('0.10.26', '-Xep:NullAway:OFF -Xep:NullAway', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-XepDisableAllChecks', '', ''),
        ('0.10.26', '-XepDisableAllChecks -Xep:NullAway:WARN', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-Xep:NullAway:WARN -XepDisableAllWarnings', '', ''),
        ('0.10.26', '-XepDisableAllWarnings -Xep:NullAway:WARN', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-Xep:NullAway:WARN -XepDisableAllWarnings -Xep:NullAway', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-XepDisableAllWarnings', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-XepAllErrorsAsWarnings -XepDisableAllWarnings', '', ''),
        ('0.10.26', '-XepAllErrorsAsWarnings -Xep:NullAway:ERROR -XepDisableAllWarnings', '', 'set JAVAC_FLAGS'),
        ('0.10.26', '-XepDisableAllChecks -XepAllDisabledChecksAsWarnings', '', ''),
        (
            '0.12.15',
            '-Xep:NullAway:OFF -XepAllDisabledChecksAsWarnings',
            '-XepOpt:NullAway:OnlyNullMarked',
            '',
        ),
        (
            '0.12.15',
            '-Xep:NullAway:WARN -XepDisableAllWarnings -XepAllDisabledChecksAsWarnings',
            '-XepOpt:NullAway:OnlyNullMarked',
            '',
        ),
        (
            '0.12.15',
            '-XepDisableAllChecks -Xep:NullAway:OFF -XepAllDisabledChecksAsWarnings',
            '-XepOpt:NullAway:OnlyNullMarked',
            '',
        ),
        ('0.12.15', '-XepOpt:NullAway:OnlyNullMarked=false', '', 'set either AnnotatedPackages'),
        ('0.12.15', '-XepOpt:NullAway:OnlyNullMarked=invalid', '', 'expects true or false'),
        (
            '0.12.15',
            '-XepOpt:NullAway:AnnotatedPackages=example -XepOpt:NullAway:OnlyNullMarked',
            '',
            'set either AnnotatedPackages',
        ),
        (
            '0.12.15',
            '-XepOpt:NullAway:AnnotatedPackages=example -XepOpt:NullAway:OnlyNullMarked '
            '-XepOpt:NullAway:OnlyNullMarked=false',
            '',
            '',
        ),
    ],
)
def test_epilogue_configures_nullaway_scope(tmp_path, errors, version, flags, expected_default, expected_error):
    make_contrib(tmp_path, version)
    unit = FakeUnit(
        str(tmp_path),
        **with_nullaway(NULLAWAY_REAL_VERSION=version, JAVAC_OPTS=flags),
    )

    java._CHECK_NULLAWAY(unit)

    assert unit.get('_NULLAWAY_SCOPE_DEFAULT') == expected_default
    if expected_error:
        assert len(errors) == 1
        assert expected_error in errors[0]
    else:
        assert errors == []


@pytest.mark.parametrize(
    'flags, version, expected',
    [
        ('-Xep:NullAway:OFF', '0.12.15', '-XepOpt:NullAway:OnlyNullMarked'),
        ('-XepDisableAllChecks', '0.12.15', '-XepOpt:NullAway:OnlyNullMarked'),
        ('-Xep:NullAway:OFF -XepOpt:NullAway:AnnotatedPackages=example', '0.12.15', ''),
        ('-Xep:NullAway:OFF -XepOpt:NullAway:OnlyNullMarked=false', '0.12.15', ''),
        ('-Xep:NullAway:OFF', '0.10.26', ''),
    ],
)
def test_epilogue_exports_default_scope_for_disabled_nullaway(tmp_path, errors, flags, version, expected):
    make_contrib(tmp_path, version)
    unit = FakeUnit(str(tmp_path), **with_nullaway(NULLAWAY_REAL_VERSION=version, JAVAC_OPTS=flags))

    java._CHECK_NULLAWAY(unit)

    assert unit.get('_NULLAWAY_SCOPE_DEFAULT') == ''
    assert unit.get('_NULLAWAY_SCOPE_EXPORT_DEFAULT') == expected
    assert not errors


def test_epilogue_is_silent_without_nullaway(tmp_path, errors):
    java._CHECK_NULLAWAY(FakeUnit(str(tmp_path)))

    assert errors == []


@pytest.mark.parametrize(
    'flag',
    [
        '-XepOpt:NullAway:OnlyNullMarked=true',
        '-XepOpt:NullAway:OnlyNullMarked',
        '-Xep:NullAway:ERROR',
        '-Xep:NullAway',
        '-XepIgnoreUnknownCheckNames -Xep:NullAway:OFF',
    ],
)
def test_error_prone_preserves_nullaway_flags_without_nullaway(errors, flag):
    unit = FakeUnit(ERROR_PRONE_VALUE='yes', JAVAC_FLAGS_VALUE=f'"MACRO_CALLS_DELIM" -Xlint:all {flag}')

    java._CHECK_NULLAWAY(unit)

    assert errors == []


@pytest.mark.parametrize(
    'error_prone, flags',
    [
        ('', '-XepOpt:NullAway:OnlyNullMarked'),
        ('yes', '-Xep:NullAwayOther:WARN -XepOpt:NullAwayOther:Option -Xlint:all -Aexample=-Xep:NullAway:ERROR'),
    ],
)
def test_unrelated_javac_flags_do_not_require_nullaway(errors, error_prone, flags):
    unit = FakeUnit(ERROR_PRONE_VALUE=error_prone, JAVAC_FLAGS_VALUE=f'"MACRO_CALLS_DELIM" {flags}')

    java._CHECK_NULLAWAY(unit)

    assert errors == []


@pytest.mark.parametrize(
    'variables, expected',
    [
        pytest.param(
            {'USE_NULLAWAY_VALUE': 'yes'},
            'USE_NULLAWAY() requires USE_ERROR_PRONE()',
            id='nullaway_without_error_prone',
        ),
        pytest.param(
            with_nullaway(USE_SYSTEM_ERROR_PRONE='yes', NULLAWAY_REAL_VERSION='0.10.14'),
            'not available with USE_SYSTEM_ERROR_PRONE',
            id='system_error_prone',
        ),
        pytest.param(
            with_nullaway(JDK_REAL_VERSION='8'),
            'no NullAway version for JDK 8',
            id='jdk_off_the_ladder',
        ),
        pytest.param(
            with_nullaway(NULLAWAY_REAL_VERSION='0.10.99'),
            '0.10.99 is not in Arcadia',
            id='version_not_imported',
        ),
    ],
)
def test_epilogue_reports_a_broken_setup(tmp_path, errors, variables, expected):
    java._CHECK_NULLAWAY(FakeUnit(str(tmp_path), **variables))

    assert len(errors) == 1
    assert expected in errors[0]


@pytest.mark.parametrize(
    'arguments, expected',
    [
        ((), ''),
        (('0.12.15',), ''),
        (('0.12',), 'major.minor.patch'),
        (('../0.12.15',), 'major.minor.patch'),
        (('0.12.15', '0.13.8'), 'accepts at most one version'),
    ],
)
def test_nullaway_version_arguments(errors, arguments, expected):
    java._CHECK_NULLAWAY_VERSION_ARGS(FakeUnit(), *arguments)

    if expected:
        assert len(errors) == 1
        assert expected in errors[0]
    else:
        assert errors == []


@pytest.mark.parametrize(
    'version, error_prone, jdk, expected',
    [
        ('0.10.14', '2.7.1', '11', ''),
        ('0.10.15', '2.9.9', '11', 'requires Error Prone 2.10.0'),
        ('0.10.15', '2.10.0', '17', ''),
        ('0.10.19', '2.10.0', '17', ''),
        ('0.10.20', '2.23.0', '21', 'requires Error Prone 2.24.0'),
        ('0.10.20', '2.24.0', '21', ''),
        ('0.10.21', '2.10.0', '17', ''),
        ('0.10.27', '2.10.0', '17', ''),
        ('0.11.0', '2.13.9', '17', 'requires Error Prone 2.14.0'),
        ('0.11.0', '2.14.0', '17', ''),
        ('0.12.15', '2.10.0', '17', 'requires Error Prone 2.14.0'),
        ('0.12.15', '2.30.0', '21', ''),
        ('0.13.0', '2.35.9', '21', 'requires Error Prone 2.36.0'),
        ('0.13.0', '2.36.0', '17', ''),
        ('0.13.8', '2.30.0', '21', 'requires Error Prone 2.36.0'),
        ('0.13.8', '2.36.0', '11', 'requires JDK 17'),
        ('0.13.8', '2.42.0', '17', ''),
        ('0.13.8', '2.43.0', '17', 'requires JDK 21'),
        ('0.13.8', '2.43.0', '21', ''),
        ('1.0.0', '3.0.0', '21', ''),
    ],
)
def test_epilogue_rejects_only_known_version_incompatibility(tmp_path, errors, version, error_prone, jdk, expected):
    make_contrib(tmp_path, version)
    unit = FakeUnit(
        str(tmp_path),
        **with_nullaway(
            NULLAWAY_REAL_VERSION=version,
            ERROR_PRONE_VERSION=error_prone,
            JDK_REAL_VERSION=jdk,
            JAVAC_OPTS='-XepOpt:NullAway:AnnotatedPackages=example',
        ),
    )

    java._CHECK_NULLAWAY(unit)

    if expected:
        assert len(errors) == 1
        assert expected in errors[0]
    else:
        assert errors == []

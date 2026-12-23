import pytest

import ytest


class Unit:
    def __init__(self, **values):
        self.values = values

    def path(self):
        return '$S/project/module'

    def get(self, name):
        return self.values.get(name, '')

    def set(self, pair):
        name, value = pair
        self.values[name] = value

    def message(self, message):
        pytest.fail(str(message))


@pytest.mark.parametrize('script', ['py3test.bin', 'exectest', 'gofmt'])
def test_dump_test_records_module_directory(script):
    dart = {
        'SCRIPT-REL-PATH': script,
        'SOURCE-FOLDER-PATH': 'project/module/src',
        'TEST-NAME': script,
    }
    data = ytest.dump_test(Unit(), dart)
    assert 'BUILD-FOLDER-PATH: project/module\n' in data
    assert 'SOURCE-FOLDER-PATH: project/module/src\n' in data
    assert 'BUILD-FOLDER-PATH' not in dart


def test_dump_test_preserves_explicit_build_folder_path():
    dart = {
        'SCRIPT-REL-PATH': 'py3test.bin',
        'SOURCE-FOLDER-PATH': 'project/module',
        'BUILD-FOLDER-PATH': 'project/explicit',
        'TEST-NAME': 'test',
    }
    data = ytest.dump_test(Unit(), dart)
    assert 'BUILD-FOLDER-PATH: project/explicit\n' in data
    assert data.count('BUILD-FOLDER-PATH:') == 1


@pytest.mark.parametrize('env', ['"VAR=first\nsecond"', b'"VAR=first\nsecond"'])
def test_dump_test_rejects_multiline_fields(monkeypatch, env):
    errors = []
    monkeypatch.setattr(ytest.ymake, 'report_configure_error', errors.append, raising=False)
    dart = {
        'SCRIPT-REL-PATH': 'py3test.bin',
        'SOURCE-FOLDER-PATH': 'project/module',
        'TEST-NAME': 'test',
        'TEST-ENV': env,
    }
    assert ytest.dump_test(Unit(), dart) is None
    assert errors == ['Test metadata field [[alt1]]TEST-ENV[[rst]] must be a single line']


@pytest.mark.parametrize(
    'config_type, override, expected_default, expected_project',
    [
        ('', '', 'shared.yaml', 'mapped.yaml'),
        ('.clang-tidy', '', 'shared.yaml', 'project/.clang-tidy'),
        ('.clang-tidy-qm', '', 'shared.yaml', 'project/.clang-tidy-qm'),
        ('.clang-tidy', 'scan.yaml', 'scan.yaml', 'scan.yaml'),
    ],
)
def test_clang_tidy_config_selection(monkeypatch, config_type, override, expected_default, expected_project):
    unit = Unit(_CLANG_TIDY_CONFIG_TYPE=config_type, MODULE_COMMON_CONFIGS_DIR='project', TIDY_CONFIG=override)
    monkeypatch.setattr(ytest, 'get_default_tidy_config', lambda unit: 'shared.yaml')
    monkeypatch.setattr(ytest, 'ordered_tidy_map', [('project/', 'mapped.yaml')])
    monkeypatch.setattr(ytest, 'create_dart_record', lambda *args: None)

    ytest.clang_tidy(unit)

    assert unit.get('DEFAULT_TIDY_CONFIG') == expected_default
    assert unit.get('PROJECT_TIDY_CONFIG') == expected_project


@pytest.mark.parametrize(
    'directory, config_type',
    [
        ('', '.clang-tidy'),
        ('project', '.'),
        ('project', '..'),
        ('project', '../other/.clang-tidy'),
        ('project', 'subdir/.clang-tidy'),
        ('project', '/tmp/.clang-tidy'),
        ('project', r'..\other.yaml'),
    ],
)
def test_clang_tidy_requires_local_config(monkeypatch, directory, config_type):
    errors = []
    monkeypatch.setattr(ytest.ymake, 'report_configure_error', errors.append, raising=False)
    unit = Unit(_CLANG_TIDY_CONFIG_TYPE=config_type, MODULE_COMMON_CONFIGS_DIR=directory)

    assert ytest.get_project_tidy_config(unit) is None
    assert len(errors) == 1
    assert 'linters.make.inc' in errors[0]

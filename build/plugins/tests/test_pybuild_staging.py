import pytest

import pybuild


class FakeUnit:
    def __init__(self, resolved_path, variables=None):
        self.resolved_path = resolved_path
        self.variables = {'_PYTHON_VER': '3', 'NO_PYTHON_INCLS': 'yes', 'NO_EXTENDED_SOURCE_SEARCH': 'yes'}
        self.variables.update(variables or {})
        self.compilations = []
        self.resources = []
        self.packs = []

    def path(self):
        return '$S/devtools/example'

    def get(self, name):
        return self.variables.get(name[0] if isinstance(name, list) else name, '')

    def set(self, args):
        self.variables[args[0]] = args[1]

    def resolve_arc_path(self, path):
        if isinstance(self.resolved_path, dict):
            path = path[0] if isinstance(path, list) else path
            return self.resolved_path[path.removeprefix('devtools/example/')]
        return self.resolved_path

    def on_py3_compile_bytecode(self, args):
        self.compilations.append(('ordinary', args))

    def on_py3_compile_selective_bytecode(self, args):
        self.compilations.append(('selective', args))

    def on_py_compile_bytecode(self, args):
        self.compilations.append(('python2', args))

    def on_py3_resfs_pack(self, args):
        self.packs.append(('ordinary', args))

    def on_py3_resfs_pack_selective(self, args):
        self.packs.append(('selective', args))

    def onresource_files(self, args):
        self.resources.append(args)

    def onresource(self, args):
        self.resources.append(args)

    def on_swig_python_c(self, args):
        raise AssertionError('Unexpected SWIG compilation')

    def on_swig_python_cpp(self, args):
        raise AssertionError('Unexpected SWIG compilation')


@pytest.mark.parametrize(
    'source', ['generated.py', 'generated/source.py', '${ARCADIA_BUILD_ROOT}/devtools/example/generated.py']
)
@pytest.mark.parametrize('root', ['$B', '$U'])
@pytest.mark.parametrize('selective', [False, True])
def test_build_root_compilation_requires_explicit_opt_in(source, root, selective):
    unit = FakeUnit(root + '/devtools/example/generated.py')
    args = ['SELECTIVE_INPUTS'] if selective else []

    pybuild.PY_SRCS(unit, *args, source)

    assert len(unit.compilations) == 1
    kind, args = unit.compilations[0]
    assert kind == ('selective' if selective else 'ordinary')
    assert args[1] == source
    assert any(args[2] + '.yapyc3' in call for call in unit.resources)


@pytest.mark.parametrize('source', ['ordinary.py', 'generated/ordinary.py'])
@pytest.mark.parametrize('selective', [False, True])
def test_source_root_compilation_obeys_explicit_opt_in(source, selective):
    unit = FakeUnit('$S/devtools/example/' + source)
    args = ['SELECTIVE_INPUTS'] if selective else []

    pybuild.PY_SRCS(unit, *args, source)

    assert len(unit.compilations) == 1
    assert unit.compilations[0][0] == ('selective' if selective else 'ordinary')


def test_no_bytecode_mode_does_not_emit_a_compiler_action():
    unit = FakeUnit('$B/devtools/example/generated.py', {'PYBUILD_NO_PYC': 'yes'})

    pybuild.PY_SRCS(unit, 'SELECTIVE_INPUTS', 'generated.py')

    assert not unit.compilations


def test_python2_keeps_its_existing_compiler_macro():
    unit = FakeUnit('$B/devtools/example/generated.py', {'PYTHON2': 'yes'})

    pybuild.PY_SRCS(unit, 'SELECTIVE_INPUTS', 'generated.py')

    assert len(unit.compilations) == 1
    assert unit.compilations[0][0] == 'python2'


@pytest.mark.parametrize('roots', [('$B', '$B'), ('$S', '$B'), ('$B', '$S'), ('$S', '$S')])
@pytest.mark.parametrize('without_bytecode', [False, True])
@pytest.mark.parametrize('selective', [False, True])
def test_static_packs_obey_explicit_opt_in(roots, without_bytecode, selective):
    sources = ('first.py', 'second.py')
    resolved = {source: root + '/devtools/example/' + source for source, root in zip(sources, roots)}
    variables = {'_PY3_RESFS_STATIC': 'yes', 'PY3_RESFS_PACK_GROUP': '1000000'}
    if without_bytecode:
        variables['PYBUILD_NO_PYC'] = 'yes'
    unit = FakeUnit(resolved, variables)
    args = ['SELECTIVE_INPUTS'] if selective else []

    pybuild.PY_SRCS(unit, *args, *sources)

    assert not unit.compilations
    assert len(unit.packs) == 1
    kind, pack = unit.packs[0]
    assert kind == ('selective' if selective else 'ordinary')
    source_start = pack.index('SRC') + 1
    assert pack[source_start : source_start + len(sources)] == list(sources)
    assert ('--no-pyc' in pack) == without_bytecode


@pytest.mark.parametrize('static', [False, True])
@pytest.mark.parametrize('reverse', [False, True])
def test_selective_inputs_is_scoped_to_one_py_srcs_call(static, reverse):
    resolved = {name: '$B/devtools/example/' + name for name in ('first.py', 'second.py')}
    unit = FakeUnit(resolved, {'_PY3_RESFS_STATIC': 'yes' if static else ''})
    calls = [('SELECTIVE_INPUTS', 'first.py'), ('second.py',)]
    if reverse:
        calls.reverse()

    for args in calls:
        pybuild.PY_SRCS(unit, *args)

    emitted = unit.packs if static else unit.compilations
    assert [kind for kind, args in emitted] == (['ordinary', 'selective'] if reverse else ['selective', 'ordinary'])

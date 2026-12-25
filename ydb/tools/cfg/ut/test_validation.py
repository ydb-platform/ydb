import pytest
from jsonschema.exceptions import ValidationError

from ydb.tools.cfg import validation
from ydb.tools.cfg.base import ClusterDetailsProvider


def test_extra_sections():
    sections = {
        'cache': {'type': 'object', 'properties': {'size': {'type': 'integer', 'minimum': 1}}},
        'routing': {'enum': ['local', 'remote']},
    }
    validator = validation.default_validator(extra_sections=sections)
    template = {'static_erasure': 'none', 'hosts': [{'name': 'node'}]}
    validator.validate(template)
    validator.validate(dict(template, cache={'size': 1}, routing='local'))

    for config, path in [({'cache': {'size': 0}}, ['cache', 'size']), ({'routing': 'other'}, ['routing'])]:
        with pytest.raises(ValidationError) as error:
            validator.validate(dict(template, **config))
        assert list(error.value.path) == path


def test_extra_sections_are_isolated():
    sections = {'routing': {'enum': ['local']}}
    validator = validation.default_validator(extra_sections=sections)
    sections['routing']['enum'].append('remote')
    template = {'static_erasure': 'none', 'hosts': [{'name': 'node'}], 'routing': 'remote'}
    with pytest.raises(ValidationError):
        validator.validate(template)
    validation.default_validator(extra_sections=sections).validate(template)
    validation.default_validator().validate(template)


@pytest.mark.parametrize('service', ['nbs', 'nbs_control'])
def test_extra_sections_supplement_database_overrides(service):
    storage = {'properties': {'authorization_mode': {'enum': ['AUTH']}}}
    section = {'properties': {'storage': storage}}
    validator = validation.default_validator(extra_sections={'nbs': section, 'nbs_control': section})
    config = {'storage': {'authorization_mode': 'AUTH'}}
    template = {
        'static_erasure': 'none',
        'hosts': [{'name': 'node'}],
        'domains': [{
            'domain_name': 'Root',
            'databases': [{'name': 'db', 'overridden_configs': {service: config}}],
        }],
    }

    def validate():
        ClusterDetailsProvider(template, None, validator=validator, database='/Root/db')

    validate()
    config['enable'] = 'invalid'
    with pytest.raises(ValidationError) as error:
        validate()
    assert list(error.value.path) == [service, 'enable']

    config['enable'] = True
    config['storage']['authorization_mode'] = 'UNKNOWN'
    with pytest.raises(ValidationError) as error:
        validate()
    assert list(error.value.path) == [service, 'storage', 'authorization_mode']

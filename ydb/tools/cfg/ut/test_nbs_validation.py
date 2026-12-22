import pytest
from jsonschema.exceptions import ValidationError

from ydb.tools.cfg import validation
from ydb.tools.cfg.base import ClusterDetailsProvider


@pytest.mark.parametrize('service', ['nbs', 'nbs_control'])
@pytest.mark.parametrize('section,field', [
    ('storage', 'authorization_mode'),
    ('storage', 'channel_allocation_mode'),
    ('storage', 'volume_preemption_type'),
    ('diagnostics', 'host_name_scheme'),
])
def test_nbs_enums(service, section, field):
    enums = {
        'storage': {
            'authorization_mode': ['AUTH'],
            'channel_allocation_mode': ['ALLOC'],
            'volume_preemption_type': ['PREEMPT'],
        },
        'diagnostics': {'host_name_scheme': ['HOST']},
    }
    validator = validation.default_validator(nbs_enums=enums)
    config = {section: {field: enums[section][field][0]}}
    template = {'static_erasure': 'none', 'hosts': [{'name': 'node'}], service: config}
    validator.validate(template)

    config[section][field] = 'UNKNOWN'
    with pytest.raises(ValidationError) as error:
        validator.validate(template)
    assert list(error.value.path) == [service, section, field]
    validation.default_validator().validate(template)


def test_nbs_enums_in_database_overrides():
    overrides = {'nbs_control': {'storage': {'authorization_mode': 'UNKNOWN'}}}
    template = {
        'static_erasure': 'none',
        'hosts': [{'name': 'node'}],
        'domains': [{
            'domain_name': 'Root',
            'databases': [{'name': 'db', 'overridden_configs': overrides}],
        }],
    }
    validator = validation.default_validator(nbs_enums={'storage': {'authorization_mode': ['AUTH']}})
    with pytest.raises(ValidationError) as error:
        ClusterDetailsProvider(template, None, validator=validator, database='/Root/db')
    assert list(error.value.path) == ['nbs_control', 'storage', 'authorization_mode']

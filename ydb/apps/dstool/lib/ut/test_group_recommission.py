import json
from unittest.mock import patch

import pytest

from ydb.apps.dstool.lib import commands, common
from ydb.apps.dstool.lib.arg_parser import ArgumentParser

GROUP = 0x80000001


def _run(*options):
    parser = ArgumentParser()
    parser.add_argument('--dry-run', action='store_true')
    command_map = commands.make_command_map_by_structure(parser.add_subparsers(dest='global_command', required=True))
    args = parser.parse_args([*options, '--group-ids', str(GROUP), '--format', 'json'])
    command_map[args.global_command](args)


@pytest.fixture
def group():
    base = common.kikimr_bsconfig.TBaseConfig()
    group = base.Group.add(GroupId=GROUP, GroupGeneration=42)
    with patch.object(common, 'fetch_base_config', return_value=base):
        yield group


@pytest.mark.parametrize('cancel', [True, False])
@pytest.mark.parametrize('dry_run', [True, False])
def test_request_accepted(group, capsys, cancel, dry_run):
    group.VirtualGroupInfo.RecommissionPhase = 'copying' if cancel else 'decommitted'
    response = common.kikimr_bsconfig.TConfigResponse(
        Success=not dry_run, ErrorDescription='transaction rollback' if dry_run else '')
    action = 'cancel' if cancel else 'start'
    with patch.object(common, 'invoke_bsc_request', return_value=response) as invoke:
        _run(*(['--dry-run'] if dry_run else []), 'group', 'recommission', '--' + action)
    request = invoke.call_args.args[0]
    assert request.Rollback == dry_run
    cmd = request.Command[0].RecommissionGroups
    assert list(cmd.GroupIds) == [GROUP]
    assert cmd.Cancel == cancel
    assert json.loads(capsys.readouterr().out) == [{
        'GroupId': GROUP,
        'Request': action,
        'Status': 'dry-run' if dry_run else 'accepted',
    }]


def test_cancel_requires_controller_support(group):
    group.VirtualGroupInfo.DecommitStatus = common.TGroupDecommitStatus.DONE
    with patch.object(common, 'invoke_bsc_request') as invoke, pytest.raises(common.QueryError):
        _run('group', 'recommission', '--cancel')
    invoke.assert_not_called()


def test_cancel_races_publication(group, capsys):
    group.VirtualGroupInfo.RecommissionPhase = 'copying'
    response = common.kikimr_bsconfig.TConfigResponse(ErrorDescription='group already physical')
    with patch.object(common, 'invoke_bsc_request', return_value=response), pytest.raises(SystemExit) as exc:
        _run('group', 'recommission', '--cancel')
    assert exc.value.code == 1
    assert response.ErrorDescription in capsys.readouterr().out


@pytest.mark.parametrize('phase,can_cancel', [
    ('preparing', True), ('waiting for slots', True), ('copying', True), ('cancelling', False),
    ('decommitted', False), ('retiring', False), ('physical', False),
])
def test_status(group, capsys, phase, can_cancel):
    if phase == 'physical':
        group.VSlotId.add(NodeId=1)
    else:
        group.VirtualGroupInfo.RecommissionPhase = phase
        if phase == 'decommitted':
            group.VirtualGroupInfo.ErrorReason = 'insufficient space'
    with patch.object(common, 'invoke_bsc_request') as invoke:
        _run('group', 'recommission', '--status')
    invoke.assert_not_called()
    row, = json.loads(capsys.readouterr().out)
    assert row['Phase'] == phase
    assert row['CanCancel'] == can_cancel
    if phase == 'decommitted':
        assert row['ErrorReason'] == 'insufficient space'

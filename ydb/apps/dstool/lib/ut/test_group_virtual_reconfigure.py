import argparse
from unittest.mock import patch

import pytest

from ydb.apps.dstool.lib import dstool_cmd_group_update_s3 as update_s3
from ydb.apps.dstool.lib import dstool_cmd_group_virtual_reconfigure as reconfigure


@pytest.mark.parametrize('with_settings', [False, True])
@pytest.mark.parametrize('confirm_route_change', [False, True])
def test_empty_s3_settings_on_wire(tmp_path, with_settings, confirm_route_change):
    parser = argparse.ArgumentParser()
    reconfigure.add_options(parser)
    options = ['--name', 'vg']
    if confirm_route_change:
        options.append('--confirm-s3-route-change')
    if with_settings:
        settings = tmp_path / 'empty.json'
        settings.write_text('{}')
        options.extend(['--s3-settings', str(settings)])
    args = parser.parse_args(options)
    args.dry_run = True
    with (
        patch.object(reconfigure.common, 'invoke_bsc_request') as invoke,
        patch.object(reconfigure.common, 'print_request_result'),
    ):
        reconfigure.do(args)
    if args.s3_settings:
        args.s3_settings.close()
    request = invoke.call_args.args[0]
    cmd = request.FromString(request.SerializeToString()).Command[0].ReconfigureVirtualGroup
    assert cmd.HasField('S3BackendSettings') == with_settings
    assert cmd.ConfirmS3RouteChange == confirm_route_change


@pytest.mark.parametrize('wrapped', [True, False])
def test_config_diagnostics_hide_credentials(wrapped):
    from ydb.apps.dstool.lib import common

    request = common.kikimr_bsconfig.TConfigRequest()
    for cmd in (request.Command.add().AllocateVirtualGroup, request.Command.add().ReconfigureVirtualGroup):
        cmd.Name = 'visible-name'
        s3 = cmd.S3BackendSettings.Settings
        s3.AccessKey = 'private-access'
        s3.SecretKey = 'private-secret'
        s3.SecretableAccessKey.Value.Data = 'private-value'
    update = request.Command.add().UpdateBlobDepotS3.Update
    update.Credentials.AccessKey = 'private-update-access'
    update.Credentials.SecretKey = 'private-update-secret'
    if wrapped:
        request = common.kikimr_msgbus.TBlobStorageConfigRequest(Request=request, SecurityToken='private-token')
    displayed = str(common._bsc_request_for_display(request))
    assert 'private-' not in displayed
    assert 'visible-name' in displayed
    assert 'private-secret' in str(request)


@pytest.mark.parametrize('target,field', [('--backup-pile', 'BackupPileName'), ('--virtual-group', 'VirtualGroupName')])
@pytest.mark.parametrize('dry_run', [False, True])
def test_partial_s3_update(tmp_path, target, field, dry_run):
    parser = argparse.ArgumentParser()
    update_s3.add_options(parser)
    keys = tmp_path / 'keys.json'
    keys.write_text('{"access_key": "id", "secret_key": "key"}')
    route = tmp_path / 'route.json'
    route.write_text('{}')
    args = parser.parse_args([target, 'archive', '--credentials', str(keys), '--route', str(route), '--confirm-s3-route-change'])
    args.dry_run = dry_run
    response = update_s3.common.kikimr_bsconfig.TConfigResponse(
        Success=not dry_run, ErrorDescription='transaction rollback' if dry_run else '')
    with args.credentials, args.route, patch.object(update_s3.common, 'invoke_bsc_request', return_value=response) as invoke:
        update_s3.do(args)
    cmd = invoke.call_args.args[0].Command[0].UpdateBlobDepotS3
    assert cmd.WhichOneof('Target') == field and getattr(cmd, field) == 'archive'
    assert cmd.ConfirmS3RouteChange
    assert cmd.Update.HasField('Route')
    assert cmd.Update.Credentials.SecretKey == 'key'


@pytest.mark.parametrize('quiet', [False, True])
def test_partial_s3_update_rejected(tmp_path, capsys, quiet):
    parser = argparse.ArgumentParser()
    update_s3.add_options(parser)
    route = tmp_path / 'route.json'
    route.write_text('{"Settings": {"Endpoint": "s3.example.com"}}')
    args = parser.parse_args(['--backup-pile', 'archive', '--route', str(route)])
    args.dry_run = False
    args.quiet = quiet
    response = update_s3.common.kikimr_bsconfig.TConfigResponse(ErrorDescription='Route change requires confirmation')
    with (
        args.route,
        patch.object(update_s3.common, 'invoke_bsc_request', return_value=response),
        pytest.raises(SystemExit) as exc,
    ):
        update_s3.do(args)
    assert exc.value.code == 1
    error = capsys.readouterr().err
    if quiet:
        assert not error
    else:
        assert response.ErrorDescription in error

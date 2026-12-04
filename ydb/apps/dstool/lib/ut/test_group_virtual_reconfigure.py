import argparse
from unittest.mock import Mock, patch

import pytest

from ydb.apps.dstool.lib import common, dstool_cmd_group_virtual_reconfigure as reconfigure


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


def test_s3_request_diagnostics(capsys):
    request = common.kikimr_bsconfig.TConfigRequest()
    settings = request.Command.add().ReconfigureVirtualGroup.S3BackendSettings.Settings
    settings.Bucket = 'visible-bucket'
    settings.AccessKey = 'private-access'
    settings.SecretKey = 'private-secret'
    settings.SecretableAccessKey.Value.Data = 'private-nested'
    request_bytes = request.SerializeToString()
    response = common.kikimr_bsconfig.TConfigResponse(ErrorDescription='unknown group')
    common.print_request_result(argparse.Namespace(), request, response)
    failure = capsys.readouterr().err
    assert 'unknown group' in failure
    assert request.SerializeToString() == request_bytes

    envelope = common.kikimr_msgbus.TBlobStorageConfigRequest(Request=request, SecurityToken='private-token')
    envelope_bytes = envelope.SerializeToString()
    stub = Mock()
    stub.return_value.BlobStorageConfig.return_value = response
    endpoint = common.EndpointInfo('grpc', 'localhost', 2135, 8765)
    with (
        patch.object(common, 'connection_params', argparse.Namespace(debug=True)),
        patch.object(common.grpc, 'insecure_channel'),
    ):
        common.invoke_grpc('BlobStorageConfig', envelope, endpoint=endpoint, stub_factory=stub)
    stub.return_value.BlobStorageConfig.assert_called_once_with(envelope)
    assert envelope.SerializeToString() == envelope_bytes
    for output in (failure, capsys.readouterr().err):
        assert 'visible-bucket' in output
        assert 'private-' not in output

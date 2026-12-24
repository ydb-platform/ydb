#!/usr/bin/env python
# -*- coding: utf-8 -*-
import logging
import time
import os

from ydb.tests.library.common.msgbus_types import MessageBusStatus
from ydb.tests.library.common.protobuf_ss import TSchemeOperationStatus

import grpc
import six
import functools

from google.protobuf.text_format import Parse
from ydb.core.protos import blobstorage_base3_pb2
from ydb.core.protos import blobstorage_config_pb2, flat_tx_scheme_pb2
import ydb.core.protos.msgbus_pb2 as msgbus
import ydb.core.protos.grpc_pb2_grpc as grpc_server
from ydb.core.protos.schemeshard import operations_pb2 as schemeshard_pb2
from ydb.public.api.protos.ydb_status_codes_pb2 import StatusIds
from ydb.public.api.grpc.draft import ydb_tablet_v1_pb2_grpc as grpc_tablet_service
from ydb.public.api.protos.draft.ydb_tablet_pb2 import RestartTabletRequest
from collections import namedtuple

logger = logging.getLogger(__name__)


class FlatTxId(namedtuple('FlatTxId', ['tx_id', 'schemeshard_tablet_id'])):
    @staticmethod
    def from_response(response):
        return FlatTxId(
            tx_id=response.FlatTxId.TxId,
            schemeshard_tablet_id=response.FlatTxId.SchemeShardTabletId
        )


def kikimr_client_factory(server, port, cluster=None, retry_count=1, timeout=10):
    return KiKiMRMessageBusClient(
        server, port, cluster=cluster,
        retry_count=retry_count, timeout=timeout
    )


def channels_list():
    return os.getenv('CHANNELS_LIST', '')


def to_bytes(v):
    if v is None:
        return None

    if not isinstance(v, six.binary_type):
        try:
            return bytes(v, 'utf-8')
        except Exception as e:
            raise ValueError(str(e), type(v))
    return v


class StubWithRetries(object):
    __slots__ = ('_stub', '_retry_count', '_retry_min_sleep', '_retry_max_sleep', '_timeout', '__dict__')

    def __init__(self, stub, retry_count=4, retry_min_sleep=0.1, retry_max_sleep=3, timeout=10):
        self._stub = stub
        self._retry_count = retry_count
        self._retry_min_sleep = retry_min_sleep
        self._retry_max_sleep = retry_max_sleep
        self._timeout = timeout

    def __getattr__(self, method):
        target = getattr(self._stub, method)

        @functools.wraps(target)
        def wrapper(*args, **kwargs):
            if 'timeout' not in kwargs:
                kwargs['timeout'] = self._timeout

            retries = self._retry_count
            next_sleep = self._retry_min_sleep
            while True:
                try:
                    return target(*args, **kwargs)
                except (RuntimeError, grpc.RpcError):
                    retries -= 1
                    if retries <= 0:
                        raise
                    time.sleep(next_sleep)
                    next_sleep = min(next_sleep * 2, self._retry_max_sleep)

        setattr(self, method, wrapper)
        return wrapper


class KiKiMRMessageBusClient(object):
    def __init__(self, server, port, cluster=None, retry_count=1, timeout=10):
        self.server = server
        self.port = port
        self._cluster = cluster
        self.__domain_id = 1
        self.__retry_count = retry_count
        self.__retry_sleep_seconds = 10
        self.__timeout = timeout
        self._options = [
            ('grpc.max_receive_message_length', 64 * 10 ** 6),
            ('grpc.max_send_message_length', 64 * 10 ** 6)
        ]
        self._channel = grpc.insecure_channel("%s:%s" % (self.server, self.port), options=self._options)
        self._stub = grpc_server.TGRpcServerStub(self._channel)
        self.tablet_service = StubWithRetries(grpc_tablet_service.TabletServiceStub(self._channel), timeout=self.__timeout)
        self._auth_token = None

    def set_auth_token(self, token):
        self._auth_token = token

    def describe(self, path, token):
        request = msgbus.TSchemeDescribe()
        request.Path = path
        request.SecurityToken = token
        request.Options.ReturnPartitioningInfo = False
        return self.send(request, 'SchemeDescribe')

    def _get_invoke_callee(self, method):
        return getattr(self._stub, method)

    def _invoke_once(self, request, method):
        callee = self._get_invoke_callee(method)
        return callee(request, timeout=self.__timeout)

    def invoke(self, request, method):
        retry = self.__retry_count
        while True:
            try:
                return self._invoke_once(request, method)
            except (RuntimeError, grpc.RpcError):
                retry -= 1

                if not retry:
                    raise

                time.sleep(self.__retry_sleep_seconds)

    def close(self):
        self._channel.close()

    def update_self_heal(self, enable, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain
        command = request.Request.Command.add()
        command.EnableSelfHeal.Enable = enable
        return self.send(request, 'BlobStorageConfig')

    def read_drive_status(self, hostname, interconnect_port, drive_path=None, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain
        command = request.Request.Command.add()
        host_key = blobstorage_config_pb2.THostKey(Fqdn=hostname, IcPort=interconnect_port)
        command.ReadDriveStatus.HostKey.MergeFrom(host_key)
        if drive_path is not None:
            command.ReadDriveStatus.Path = drive_path
        response = self.send(request, 'BlobStorageConfig')
        return response

    def update_drive_status(self, hostname, interconnect_port, drive_path, status, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        command = request.Request.Command.add()
        request.Domain = domain
        host_key = blobstorage_config_pb2.THostKey(Fqdn=hostname, IcPort=interconnect_port)
        command.UpdateDriveStatus.Path = drive_path
        command.UpdateDriveStatus.HostKey.MergeFrom(host_key)
        command.UpdateDriveStatus.Status = status
        return self.send(request, 'BlobStorageConfig')

    def send_request(self, protobuf_request, method=None):
        return self.send(protobuf_request, method)

    def send_and_poll_request(self, protobuf_request, method='SchemeOperation'):
        response = self.send_request(protobuf_request, method)
        return self.__poll(response, protobuf_request.SecurityToken)

    def __poll(self, flat_transaction_response, token):
        if not MessageBusStatus.is_ok_status(flat_transaction_response.Status):
            return flat_transaction_response

        request = TSchemeOperationStatus(
            flat_transaction_response.FlatTxId.TxId,
            flat_transaction_response.FlatTxId.SchemeShardTabletId
        ).protobuf

        if token:
            request.SecurityToken = token

        return self.send_request(request, 'SchemeOperationStatus')

    def bind_storage_pools(self, domain_name, spools, token=None, timeout_seconds=120):
        request = msgbus.TSchemeOperation()
        if token:
            request.SecurityToken = token
        operation = request.Transaction.ModifyScheme
        operation.WorkingDir = '/'
        operation.OperationType = schemeshard_pb2.ESchemeOpAlterSubDomain
        operation.SubDomain.Name = domain_name
        for name, kind in spools.items():
            operation.SubDomain.StoragePools.add(Name=name, Kind=kind)

        deadline = time.time() + timeout_seconds
        return self._bind_storage_pools_with_retry(request, domain_name, spools, token, deadline)

    def _bind_storage_pools_with_retry(self, request, domain_name, spools, token, deadline):
        attempts = 0
        while True:
            attempts += 1
            try:
                response = self._invoke_once(request, 'SchemeOperation')
            except grpc.RpcError as error:
                if error.code() not in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
                    raise
                reason = error.code()
            else:
                if MessageBusStatus.is_ok_status(response.Status):
                    break
                failed = response.Status == MessageBusStatus.MSTATUS_ERROR
                if failed and attempts > 1 and response.SchemeStatus == flat_tx_scheme_pb2.StatusMultipleModifications:
                    # An earlier proposal may still be running. Do not start another alter.
                    return self._wait_for_storage_pools(domain_name, spools, token, deadline)
                if not failed or response.SchemeStatus != flat_tx_scheme_pb2.StatusNotAvailable:
                    raise RuntimeError("Cannot bind storage pools to /%s on attempt %d: %s" % (
                        domain_name, attempts, response))
                reason = response

            # A lost reply does not mean the proposal was rejected.
            logger.warning(
                "Checking storage pools on /%s after bind attempt %d: %s", domain_name, attempts, reason
            )
            time.sleep(0.5)
            result = self._wait_for_storage_pools(domain_name, spools, token, deadline, retry_on_mismatch=True)
            if result is not None:
                return result

        if response.Status == MessageBusStatus.MSTATUS_INPROGRESS:
            response = self._wait_for_scheme_transaction(response, token, deadline)
        self._wait_for_storage_pools(domain_name, spools, token, deadline)
        return response

    def _wait_for_scheme_transaction(self, response, token, deadline):
        tx = FlatTxId.from_response(response)
        if not tx.tx_id or not tx.schemeshard_tablet_id:
            raise RuntimeError("Missing storage pool transaction IDs: %s" % response)

        while time.time() < deadline:
            response = self.flat_transaction_status(tx.tx_id, tx.schemeshard_tablet_id, timeout=5, token=token)
            if response.Status == MessageBusStatus.MSTATUS_OK:
                return response
            if response.Status not in (MessageBusStatus.MSTATUS_INPROGRESS, MessageBusStatus.MSTATUS_TIMEOUT):
                raise RuntimeError("Scheme transaction %s failed: %s" % (tx, response))
        raise RuntimeError("Timed out polling scheme transaction %s: %s" % (tx, response))

    def _get_storage_pools(self, domain_name, token):
        result = self.describe('/' + domain_name, token or '')
        if result.SchemeStatus == flat_tx_scheme_pb2.StatusNotAvailable:
            return result, None
        if result.Status != MessageBusStatus.MSTATUS_OK:
            raise RuntimeError("Cannot describe /%s: SchemeStatus=%s ErrorReason=%s" % (
                domain_name, result.SchemeStatus, result.ErrorReason))
        pools = result.PathDescription.DomainDescription.StoragePools
        return result, {pool.Name: pool.Kind for pool in pools}

    def _wait_for_storage_pools(self, domain_name, spools, token, deadline, retry_on_mismatch=False):
        # Only a successful describe with missing pools permits a new proposal.
        actual = None
        delay = 0.5 if retry_on_mismatch else 1.0
        while time.time() < deadline:
            result, actual = self._get_storage_pools(domain_name, token)
            if actual is not None:
                if all(actual.get(name) == kind for name, kind in spools.items()):
                    return result
                if retry_on_mismatch and time.time() < deadline:
                    return None
            time.sleep(min(delay, max(0, deadline - time.time())))
            delay = min(delay * 2, 5)
        if actual is None:
            raise RuntimeError("Timed out describing storage pools on /%s" % domain_name)
        raise RuntimeError("Timed out checking storage pools on /%s: expected=%s actual=%s" % (
            domain_name, spools, actual))

    def flat_transaction_status(self, tx_id, tablet_id, timeout=120, token=None):
        request = msgbus.TSchemeOperationStatus()
        request.FlatTxId.TxId = tx_id
        request.FlatTxId.SchemeShardTabletId = tablet_id
        request.PollOptions.Timeout = timeout * 1000
        if token:
            request.SecurityToken = token
        return self.invoke(request, 'SchemeOperationStatus')

    def send(self, request, method):
        if self._auth_token and hasattr(request, 'SecurityToken') and not request.SecurityToken:
            request.SecurityToken = self._auth_token
        return self.invoke(request, method)

    def ddl_exec_status(self, flat_tx_id, token=None):
        return self.flat_transaction_status(flat_tx_id.tx_id, flat_tx_id.schemeshard_tablet_id, token=token)

    def add_attr(self, working_dir, name, attributes, token=None):
        request = msgbus.TSchemeOperation()
        request.Transaction.ModifyScheme.OperationType = schemeshard_pb2.ESchemeOpAlterUserAttributes
        request.Transaction.ModifyScheme.WorkingDir = working_dir
        request.Transaction.ModifyScheme.AlterUserAttributes.PathName = name

        if attributes is not None:
            for name, value in attributes.items():
                request.Transaction.ModifyScheme.AlterUserAttributes.UserAttributes.add(Key=name, Value=value)

        if token:
            request.SecurityToken = token
        return self.send_and_poll_request(request, 'SchemeOperation')

    def hive_create_tablets(self, list_of_tablets):
        request = msgbus.THiveCreateTablet()
        for tablet in list_of_tablets:
            create_tablet_cmd = request.CmdCreateTablet.add()
            create_tablet_cmd.OwnerId = tablet.owner_id
            create_tablet_cmd.OwnerIdx = tablet.owner_idx
            create_tablet_cmd.TabletType = int(tablet.type)
            create_tablet_cmd.ChannelsProfile = tablet.channels_profile
            channels = None
            if tablet.binded_channels:
                channels = tablet.binded_channels
            elif self._cluster is not None and hasattr(self._cluster, 'default_channel_bindings'):
                channels = self._cluster.default_channel_bindings
            elif channels_list() != '':
                channels = {idx: value for idx, value in enumerate(channels_list().split(";"))}
            if channels:
                for channel, storage_pool in channels.items():
                    create_tablet_cmd.BindedChannels.add(
                        StoragePoolName=storage_pool)

            if tablet.allowed_node_ids:
                create_tablet_cmd.AllowedNodeIDs.extend(tablet.allowed_node_ids)
        request.DomainUid = self.__domain_id
        return self.invoke(
            request,
            'HiveCreateTablet'
        )

    def console_request(self, request_text, raise_on_error=True):
        request = msgbus.TConsoleRequest()
        Parse(request_text, request)
        response = self.invoke(request, 'ConsoleRequest')
        if raise_on_error and response.Status.Code != StatusIds.SUCCESS:
            raise RuntimeError('console_request failed: %s: %s' % (response.Status.Code, response.Status.Reason))
        return response

    def add_config_item(self, config, cookie=None, raise_on_error=True, token=None):
        request = msgbus.TConsoleRequest()
        if token is not None:
            request.SecurityToken = token
        action = request.ConfigureRequest.Actions.add()
        item = action.AddConfigItem.ConfigItem
        if isinstance(config, str) or isinstance(config, bytes):
            Parse(config, item.Config)
        else:
            item.Config.MergeFrom(config)
        response = self.invoke(request, 'ConsoleRequest')
        if raise_on_error and response.Status.Code != StatusIds.SUCCESS:
            raise RuntimeError('add_config_item failed: %s: %s' % (response.Status.Code, response.Status.Reason))
        return response

    def tablet_kill(self, tablet_id, assert_success=False):
        request = RestartTabletRequest(tablet_id=tablet_id)
        response = self.tablet_service.RestartTablet(request)
        if assert_success:
            assert response.status == StatusIds.SUCCESS
            if response.status != StatusIds.SUCCESS:
                raise RuntimeError('ERROR: {status} {issues}'.format(status=response.status, issues=response.issues))
        return response

    def tablet_state(self, tablet_type=None, tablet_ids=()):
        request = msgbus.TTabletStateRequest()
        if tablet_type is not None:
            request.TabletType = int(tablet_type)
        if tablet_ids:
            request.TabletIDs.extend(tablet_ids)
        request.Alive = True
        return self.invoke(request, 'TabletStateRequest')

    def _send_blob_storage_config_request(self, request):
        response = self.send(request, 'BlobStorageConfig')
        if not response.HasField('BlobStorageConfigResponse'):
            raise RuntimeError('BlobStorageConfig request failed with status %s: %s' % (response.Status, response.ErrorReason))
        return response.BlobStorageConfigResponse

    def read_host_configs(self, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain
        request.Request.Command.add().ReadHostConfig.SetInParent()

        response = self._send_blob_storage_config_request(request)
        if not response.Success:
            raise RuntimeError('read_host_config request failed: %s' % response.ErrorDescription)
        status = response.Status[0]
        if not status.Success:
            raise RuntimeError('read_host_config has failed status: %s' % status.ErrorDescription)

        return status.HostConfig

    def define_host_configs(self, host_configs, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain
        for host_config in host_configs:
            request.Request.Command.add().DefineHostConfig.MergeFrom(host_config)

        response = self._send_blob_storage_config_request(request)
        if not response.Success:
            raise RuntimeError('define_host_config request failed: %s' % response.ErrorDescription)
        for i, status in enumerate(response.Status):
            if not status.Success:
                raise RuntimeError('define_host_config has failed status[%d]: %s' % (i, status))

    def read_storage_pools(self, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain
        cmd = request.Request.Command.add().ReadStoragePool
        cmd.BoxId = 0xFFFFFFFFFFFFFFFF

        response = self._send_blob_storage_config_request(request)
        if not response.Success:
            raise RuntimeError('read_storage_pools request failed: %s' % response.ErrorDescription)

        status = response.Status[0]
        if not status.Success:
            raise RuntimeError('read_storage_pools has failed status: %s' % status.ErrorDescription)

        return status.StoragePool

    def pdisk_set_all_active(self, pdisk_path=None, domain=1):
        """Equivalent to `dstool pdisk set --status=ACTIVE --pdisk-ids <pdisks>`"""
        base_config = self.query_base_config(domain=domain)

        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain

        for pdisk in base_config.BaseConfig.PDisk:
            if pdisk_path is not None and pdisk.Path != pdisk_path:
                continue
            cmd = request.Request.Command.add().UpdateDriveStatus
            cmd.HostKey.NodeId = pdisk.NodeId
            cmd.PDiskId = pdisk.PDiskId
            cmd.Status = blobstorage_base3_pb2.EDriveStatus.ACTIVE

        response = self._send_blob_storage_config_request(request)

        if not response.Success:
            raise RuntimeError('update_all_drive_status_active request failed: %s' % response.ErrorDescription)
        for i, status in enumerate(response.Status):
            if not status.Success:
                raise RuntimeError('update_all_drive_status_active has failed status[%d]: %s' % (i, status))

    def query_base_config(self, domain=1):
        request = msgbus.TBlobStorageConfigRequest()
        request.Domain = domain

        command = request.Request.Command.add()
        command.QueryBaseConfig.RetrieveDevices = True
        command.QueryBaseConfig.VirtualGroupsOnly = False

        response = self._send_blob_storage_config_request(request)
        if not response.Success:
            raise RuntimeError('query_base_config failed: %s' % response.ErrorDescription)

        status = response.Status[0]
        if not status.Success:
            raise RuntimeError('query_base_config failed: %s' % status.ErrorDescription)

        return status

    def __del__(self):
        self.close()

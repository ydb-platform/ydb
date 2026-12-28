import logging
import sys
import time

import grpc

import tenacity as tc

from ydb.core.protos import blobstorage_base3_pb2, blobstorage_disk_pb2, grpc_pb2_grpc, msgbus_pb2

logger = logging.getLogger(__name__)

BLOBSTORAGE_INIT_RETRY_DEADLINE_SECONDS = 300


class BlobstorageConfigInitFailed(Exception):
    def __init__(self, host, cmd, retcode, stdout, stderr):
        self.host = host
        self.cmd = cmd
        self.retcode = retcode
        self.stdout = stdout
        self.stderr = stderr
        super().__init__(
            "execution '{cmd}' finished with '{retcode}' retcode".format(cmd=cmd, retcode=retcode)
        )


def _execute_on_node(nodes, host, cmd):
    results = {}
    running_jobs = nodes.execute_async_ret(cmd, check_retcode=False, nodes=[host], results=results)
    nodes._check_async_execution(running_jobs, check_retcode=False, results=results)
    return results.get(host, {'retcode': -1, 'stdout': '', 'stderr': ''})


def _log_before_retry(retry_state):
    exc = retry_state.outcome.exception()
    if not isinstance(exc, BlobstorageConfigInitFailed):
        return
    logger.warning(
        "blobstorage config init failed on host=%s (attempt=%d, retcode=%s, command=%s)\n"
        "stdout is:\n%s\nstderr is:\n%s",
        exc.host,
        retry_state.attempt_number,
        exc.retcode,
        exc.cmd,
        exc.stdout,
        exc.stderr,
    )


@tc.retry(
    retry=tc.retry_if_exception_type(BlobstorageConfigInitFailed),
    wait=tc.wait_exponential(max=60),
    stop=tc.stop_after_delay(BLOBSTORAGE_INIT_RETRY_DEADLINE_SECONDS),
    reraise=True,
    before_sleep=_log_before_retry,
)
def _run_blobstorage_config_init(nodes, host, cmd):
    logger.info("Running blobstorage config init on host=%s: %s", host, cmd)
    result = _execute_on_node(nodes, host, cmd)
    retcode = result.get('retcode')
    stdout = result.get('stdout', '')
    stderr = result.get('stderr', '')
    if retcode == 0:
        logger.info("blobstorage config init succeeded on host=%s", host)
        return
    raise BlobstorageConfigInitFailed(host, cmd, retcode, stdout, stderr)


def run_blobstorage_config_init_with_retry(nodes, host, cmd):
    try:
        _run_blobstorage_config_init(nodes, host, cmd)
    except BlobstorageConfigInitFailed as exc:
        status_line = str(exc)
        logger.critical(
            "{status_line}\n"
            "stdout is:\n"
            "{stdout}\n"
            "stderr is:\n"
            "{stderr}".format(
                status_line=status_line,
                stdout=exc.stdout,
                stderr=exc.stderr,
            )
        )
        sys.exit(status_line)


def _pending_disks(config, expected, *, interface_version=None):
    # 26.3 predates TNode.Connected. Some newer controllers also use interface
    # v3, so a single true value makes Connected authoritative for all nodes.
    legacy = interface_version == 3 and not any(node.Connected for node in config.Node)
    nodes = {node.NodeId: node for node in config.Node}
    pending = dict.fromkeys(expected, 'not registered')
    for disk in config.PDisk:
        node = nodes.get(disk.NodeId)
        if node is None:
            continue
        key = (node.HostKey.Fqdn, disk.Path)
        if key not in pending:
            continue
        # On 26.3 the controller reports LastSeenTimestamp as the query time
        # while connected. Only trust metrics from the current connection.
        if not node.Connected and not (
            legacy
            and node.LastConnectTimestamp > node.LastDisconnectTimestamp
            and node.LastConnectTimestamp <= disk.PDiskMetrics.UpdateTimestamp <= node.LastSeenTimestamp
        ):
            pending[key] = 'node disconnected'
        elif disk.DriveStatus != blobstorage_base3_pb2.ACTIVE:
            pending[key] = blobstorage_base3_pb2.EDriveStatus.Name(disk.DriveStatus)
        elif not disk.PDiskMetrics.HasField('State'):
            pending[key] = 'no state reported'
        elif disk.PDiskMetrics.State != blobstorage_disk_pb2.TPDiskState.Normal:
            pending[key] = blobstorage_disk_pb2.TPDiskState.E.Name(disk.PDiskMetrics.State)
        else:
            del pending[key]
    return pending


def wait_pdisks_ready(endpoint, drives, timeout=60):
    expected = set(drives)
    if not expected:
        raise RuntimeError('No configured drives to check before database creation')
    request = msgbus_pb2.TBlobStorageConfigRequest(Domain=1)
    query = request.Request.Command.add().QueryBaseConfig
    query.SuppressVSlots = True
    query.SuppressGroups = True
    request.Request.Command.add().GetInterfaceVersion.SetInParent()
    start = time.monotonic()
    deadline = start + timeout
    ready = set()
    detail = 'no response'
    with grpc.insecure_channel(endpoint) as channel:
        stub = grpc_pb2_grpc.TGRpcServerStub(channel)
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                reply = stub.BlobStorageConfig(request, timeout=min(5, remaining))
                statuses = reply.BlobStorageConfigResponse.Status
                if reply.Status == 1 and statuses and statuses[0].Success:
                    version = statuses[1].InterfaceVersion if len(statuses) > 1 and statuses[1].Success else None
                    pending = _pending_disks(statuses[0].BaseConfig, expected, interface_version=version)
                    current = expected.difference(pending)
                    for host, path in sorted(current - ready):
                        logger.info('PDisk ready after %.3fs: %s %s', time.monotonic() - start, host, path)
                    ready = current
                    if not pending:
                        logger.info('All %d PDisks ready after %.3fs before database creation', len(expected), time.monotonic() - start)
                        return
                    detail = str(pending)
                else:
                    detail = statuses[0].ErrorDescription if statuses else f'BSC request status {reply.Status}'
            except grpc.RpcError as exc:
                detail = str(exc)
            logger.info('Waiting for PDisks on %s: %s', endpoint, detail)
            time.sleep(max(0, min(1, deadline - time.monotonic())))
    raise RuntimeError(f'PDisk readiness timeout after {timeout}s on {endpoint}: {detail}')

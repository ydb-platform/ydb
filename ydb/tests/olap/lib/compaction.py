###
# from here https://github.com/ydb-platform/benchhelpers/blob/main/tpcc/ydb/table_full_compact.py
###

import allure
import json
import re
import subprocess
import time
import logging
import ydb
from ydb import _apis, issues

from urllib.parse import quote_plus
from ydb.tests.olap.lib.ydb_cluster import YdbCluster
from multiprocessing.pool import ThreadPool


URL_TABLE_DESCRIPTION = '{url_base}/viewer/json/describe?path={path}&enums=true'
URL_EXECUTOR_INTERNALS = '{url_base}/tablets/executorInternals?TabletID={tablet_id}'
URL_FORCE_COMPACT = '{url_base}/tablets/executorInternals?TabletID={tablet_id}&force_compaction={local_table_id}'
RE_DBASE_SIZE = re.compile(r'DBase{.*?, (\d+)\)b}', re.S)
RE_LOANED_PARTS = re.compile(r'<h4>Loaned parts</h4><pre>(.*?)</pre>', re.S)
RE_FORCED_COMPACTION_STATE = re.compile(r'Forced compaction: (\w+)', re.S)


def compaction_time_left(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('Compaction deadline exceeded')
    return remaining


def _monitoring_timeout(deadline):
    return min(30, compaction_time_left(deadline)) if deadline is not None else 30


def load_json(url, *, headers=None, deadline=None):
    response = YdbCluster.monitoring_get(url, headers=headers, timeout=_monitoring_timeout(deadline))
    response.raise_for_status()
    return response.json()


def describe_table(path, *, headers=None, deadline=None):
    full_path = path if path.startswith('/') else YdbCluster.get_full_tables_path(path)
    url = URL_TABLE_DESCRIPTION.format(url_base=YdbCluster._get_service_url(probe=True), path=quote_plus(full_path))
    return load_json(url, headers=headers, deadline=deadline)


def tablet_internals(tablet_id, *, headers=None, deadline=None):
    url = URL_EXECUTOR_INTERNALS.format(url_base=YdbCluster._get_service_url(probe=True), tablet_id=tablet_id)
    response = YdbCluster.monitoring_get(url, headers=headers, timeout=_monitoring_timeout(deadline))
    response.raise_for_status()
    return response.text


def extract_loaned_parts(text):
    m = RE_LOANED_PARTS.search(text)
    if m:
        return m.group(1).split()
    else:
        return None


def extract_force_compaction_state(text):
    m = RE_FORCED_COMPACTION_STATE.search(text)
    if m:
        return m.group(1)
    else:
        return None


def start_force_compaction(tablet_id, local_table_id=1001, *, headers=None, deadline=None):
    url = URL_FORCE_COMPACT.format(url_base=YdbCluster._get_service_url(probe=True), tablet_id=tablet_id, local_table_id=local_table_id)
    response = YdbCluster.monitoring_get(url, headers=headers, timeout=_monitoring_timeout(deadline))
    response.raise_for_status()
    text = response.text
    if 'Table will be compacted in the near future' not in text:
        logging.warning(text)


def force_compact(tablet_id, deadline, local_table_id=1001, *, headers=None):
    state = extract_force_compaction_state(tablet_internals(tablet_id, headers=headers, deadline=deadline))
    if state is None:
        start_force_compaction(tablet_id, local_table_id, headers=headers, deadline=deadline)
        time.sleep(min(0.1, compaction_time_left(deadline)))
    while True:
        prev_state = state
        state = extract_force_compaction_state(tablet_internals(tablet_id, headers=headers, deadline=deadline))
        if state is None:
            return
        if state != 'Compacting' and state != prev_state:
            logging.info(f'... {state}')
        time.sleep(min(1, compaction_time_left(deadline)))


@allure.step
def force_datashard_compact_legacy(tables: list[str], timeout: float, threads: int = 100, *, token_file=None, deadline=None):
    deadline = time.monotonic() + timeout if deadline is None else deadline
    headers = YdbCluster.monitoring_headers(token_file)
    tablet_ids = []
    for table in tables:
        for p in describe_table(table, headers=headers, deadline=deadline)['PathDescription']['TablePartitions']:
            tablet_ids.append(int(p['DatashardId']))
    tablet_ids.sort()

    def generate_tasks():
        for i, tablet_id in enumerate(tablet_ids):
            yield i + 1, len(tablet_ids), tablet_id

    def process_task(task):
        index, count, tablet_id = task
        compaction_time_left(deadline)
        tablet_url = URL_EXECUTOR_INTERNALS.format(url_base=YdbCluster._get_service_url(probe=True), tablet_id=tablet_id)
        logging.info(f'[{time.ctime()}] [{index}/{count}] Compacting {tablet_id} url: {tablet_url}')
        force_compact(tablet_id, deadline, headers=headers)
        if extract_loaned_parts(tablet_internals(tablet_id, headers=headers, deadline=deadline)):
            logging.info(f'[{time.ctime()}] [{index}/{count}] !!! WARNING !!! Tablet {tablet_id} has loaned parts after compaction')

    with ThreadPool(threads) as pool:
        for _ in pool.imap_unordered(process_task, generate_tasks()):
            pass


@allure.step
def force_datashard_compact_sdk(driver, tables: list[str], timeout: float):
    deadline = time.monotonic() + timeout

    def request_settings(table):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f'Compacting {table} timed out after {timeout}s')
        return ydb.BaseRequestSettings().with_timeout(min(remaining, 30))

    with ydb.SessionPool(driver) as pool, pool.checkout(timeout=min(timeout, 10)) as session:
        for table in tables:
            # The Python SDK does not expose CompactItem through Session.alter_table.
            request = _apis.ydb_table.AlterTableRequest(session_id=session.session_id, path=table)
            request.operation_params.operation_mode = _apis.ydb_operation.OperationParams.ASYNC
            request.compact.cascade = True
            request.compact.max_shards_in_flight = 1000
            operation = driver(request, _apis.TableService.Stub, _apis.TableService.AlterTable,
                               settings=request_settings(table), preferred_endpoint=session._state.endpoint).operation
            operation_id = operation.id
            while not operation.ready:
                issues._process_response(operation)
                if not operation.id:
                    raise RuntimeError(f'YDB returned no compaction operation ID for {table}')
                time.sleep(min(1, max(0, deadline - time.monotonic())))
                operation = driver(_apis.ydb_operation.GetOperationRequest(id=operation.id),
                                   _apis.OperationService.Stub, _apis.OperationService.GetOperation,
                                   settings=request_settings(table)).operation
            try:
                issues._process_response(operation)
            finally:
                if operation_id:
                    try:
                        response = driver(_apis.ydb_operation.ForgetOperationRequest(id=operation_id),
                                          _apis.OperationService.Stub, _apis.OperationService.ForgetOperation,
                                          settings=ydb.BaseRequestSettings().with_timeout(5))
                        issues._process_response(response)
                    except issues.NotFound:
                        pass  # The server may already have removed the operation.
                    except Exception:
                        logging.warning('Could not forget compaction operation %s for %s', operation_id, table, exc_info=True)


def column_compaction_query(tables, *, include_portions=False):
    if include_portions:
        # Tiling planners expose no tasks. Track active (tablet, portion) pairs even
        # when compaction replaces portions without changing their count.
        return ' UNION ALL '.join(
            f"""SELECT {json.dumps(table)}u AS table_path, tasks.pending AS pending,
                       state.portions AS portions, state.fingerprint AS fingerprint
                FROM (
                    SELECT COUNT(*) AS pending FROM `{table}/.sys/primary_index_optimizer_stats`
                    WHERE CAST(JSON_VALUE(CAST(Details AS JsonDocument), "$.weight") AS Uint64) > 0
                ) AS tasks CROSS JOIN (
                    SELECT COUNT(*) AS portions,
                           SUM(Digest::CityHash(CAST(TabletId AS String) || ":" || CAST(PortionId AS String))) AS fingerprint
                    FROM `{table}/.sys/primary_index_portion_stats`
                    WHERE Activity = 1
                ) AS state"""
            for table in tables
        )
    return ' UNION ALL '.join(
        f"""SELECT {json.dumps(table)}u AS table_path, COUNT(*) AS pending
            FROM `{table}/.sys/primary_index_optimizer_stats`
            WHERE CAST(JSON_VALUE(CAST(Details AS JsonDocument), "$.weight") AS Uint64) > 0"""
        for table in tables
    )


def wait_column_compaction(tables, execute_query, *, timeout=None, interval=1, stable_for=0):
    deadline = None if timeout is None else time.monotonic() + timeout
    tables = list(tables)
    if not tables:
        return
    query = column_compaction_query(tables, include_portions=stable_for > 0)
    previous = {}
    stable_since = {}
    pending_tables = tables
    while pending_tables:
        poll_started = time.monotonic()
        remaining = None if deadline is None else deadline - poll_started
        if remaining is not None and remaining <= 0:
            raise TimeoutError(f'Compaction timed out for {", ".join(pending_tables)}')
        try:
            rows = {row['table_path']: row for row in execute_query(query, remaining)}
        except subprocess.TimeoutExpired:
            if deadline is None:
                raise
            # A missed poll cannot confirm stability for any table in the batch.
            stable_since.clear()
            pending_tables = tables
            logging.warning('Compaction statistics poll timed out for %s', ', '.join(tables))
            next_poll = min(deadline, poll_started + interval)
            time.sleep(max(0, next_poll - time.monotonic()))
            continue
        now = time.monotonic()
        pending_tables = []
        next_poll = now + interval
        for table in tables:
            row = rows[table]
            if row['pending']:
                stable_since.pop(table, None)
                pending_tables.append(table)
            elif stable_for:
                snapshot = (row['portions'], row['fingerprint'])
                if previous.get(table) != snapshot or table not in stable_since:
                    stable_since[table] = now
                    previous[table] = snapshot
                # The snapshot could have been read as early as the start of this poll.
                stable_at = stable_since[table] + stable_for
                if poll_started < stable_at:
                    pending_tables.append(table)
                    next_poll = min(next_poll, stable_at)
        if pending_tables:
            if deadline is not None:
                next_poll = min(next_poll, deadline)
            time.sleep(max(0, next_poll - time.monotonic()))

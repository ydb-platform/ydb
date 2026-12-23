from copy import deepcopy
import html
import json
import logging
import allure
from datetime import datetime
from ydb.tests.library.stability.utils.results_models import StressUtilTestResults
from ydb.tests.library.stability.utils.collect_errors import WardenResults
from ydb.tests.olap.lib.allure_utils import (
    NodeErrors,
    _attach_sanitizer_outputs,
    _produce_sanitizer_report,
    _set_coredumps,
    _set_logs_command,
    _mark_cell_colors,
    _set_monitoring,
    _set_node_errors
)
from ydb.tests.library.stability.utils.utils import external_param_is_true, get_ci_version, get_external_param, get_self_version
from ydb.tests.olap.lib.ydb_cluster import YdbCluster


def create_parallel_allure_report(
    result: StressUtilTestResults,
    node_errors,
    warden_results: WardenResults = None,
):
    """Creates an Allure report for workload test results.

    Args:
        result: Stress test execution results
        node_errors: List of NodeErrors with diagnostic info
        warden_results: Results from nemesis orchestrator warden checks
    """
    additional_table_strings = {}
    end_time = result.end_time if result.recoverability_result is None else result.recoverability_result.end_time
    parallel_allure_test_description(
        start_time=result.start_time,
        end_time=end_time,
        addition_table_strings=additional_table_strings,
        node_errors=node_errors,
        execution_result=result,
        warden_results=warden_results,
    )


def _environment_table(info: dict) -> str:
    rows = ''.join(
        f'<tr><th>{html.escape(key.replace("_", " ").capitalize())}</th><td>{value}</td></tr>'
        for key, value in info.items() if value is not None
    )
    return f'<h3>Environment</h3><table border="1" cellpadding="4"><tbody>{rows}</tbody></table>'


def parallel_allure_test_description(
    start_time: float,
    end_time: float,
    addition_table_strings: dict[str, any] = None,
    attachments: tuple[str, str, allure.attachment_type] = None,
    node_errors: list[NodeErrors] = None,
    addition_blocks: list[str] = [],
    execution_result: StressUtilTestResults = None,
    warden_results: WardenResults = None,
):
    """Creates a detailed Allure test description for parallel tests

    Args:
        start_time: Test start timestamp
        end_time: Test end timestamp
        addition_table_strings: Additional key-value pairs for info table
        attachments: Tuple of (body, name, type) for attachments
        node_errors: List of node error objects
        addition_blocks: Additional HTML blocks to include
        execution_result: Test execution results
        warden_results: Results from nemesis orchestrator warden checks
    """
    if addition_table_strings is None:
        addition_table_strings = {}
    if attachments is None:
        attachments = []
    if node_errors is None:
        node_errors = []

    def _pretty_str(s):
        """Convert snake_case strings to pretty display format"""
        return ' '.join(s.split('_')).capitalize()

    for body, name, type in attachments:
        allure.attach(body, name, type)

    test_info = deepcopy(YdbCluster.get_cluster_info())
    test_info['ci_version'] = get_ci_version()
    test_info['test_tools_version'] = get_self_version()
    test_info.update(addition_table_strings)

    __set_nemesis_dashboard(test_info, start_time, end_time)
    _set_monitoring(test_info, start_time, end_time)
    _set_coredumps(test_info, start_time, end_time)
    _set_logs_command(test_info, start_time, end_time)

    service_url = YdbCluster._get_service_url()
    db = test_info['database']
    test_info.update(
        {
            'table_path': YdbCluster.get_tables_path(),
            'db_admin': (
                f"<a target='_blank' href='{service_url}/monitoring/tenant?"
                f"schema=/{db}/{YdbCluster.get_tables_path()}&tenantPage=query"
                f"&diagnosticsTab=nodes&name=/{db}'>{service_url}</a>"
            ),
            'time': (
                f"{datetime.fromtimestamp(start_time).strftime('%a %d %b %y %H:%M:%S')} - "
                f"{datetime.fromtimestamp(end_time).strftime('%H:%M:%S')}"),
        }
    )

    full_environment = _environment_table(test_info)
    with allure.step('Log commands'):
        for key in ('kikimr_log', 'kernel_log'):
            command = test_info.pop(key).removeprefix('<details><code>').removesuffix('</code></details>')
            allure.attach(command, _pretty_str(key), allure.attachment_type.TEXT)

    node_html = _set_node_errors(node_errors)
    node_summary = ''
    if node_errors:
        hosts = {error.node.host for error in node_errors}
        cores = sum(len(error.core_hashes) for error in node_errors)
        node_summary = (f'<h3>Node Errors</h3><p>Affected hosts: {len(hosts)}. Core dumps: {cores}.</p>'
                        + _diagnostics_placeholder('Node diagnostics'))
        with allure.step('Node diagnostics'):
            allure.attach(node_html, 'Errors and core dump links by host', allure.attachment_type.HTML)

    overview = ''
    diagnostic_html = ''
    if warden_results is not None:
        overview = _produce_warden_checks_report(warden_results, compact=True)
        details = _attach_warden_details(warden_results)
        if details:
            overview += _diagnostics_placeholder('Warden diagnostics')
        diagnostic_html = _produce_warden_checks_report(warden_results) + details
        if warden_results.raw_response:
            try:
                raw_json = json.dumps(warden_results.raw_response, indent=2, ensure_ascii=False, default=str)
                allure.attach(raw_json, 'Warden Raw Response', allure.attachment_type.JSON)
            except Exception:
                logging.exception('Could not attach the raw warden response')

    if node_errors:
        _attach_sanitizer_outputs(node_errors)
        if external_param_is_true('save_san_logs_in_html'):
            diagnostic_html += _produce_sanitizer_report(node_errors)

    additions = '\n'.join(f'<div>\n{block}\n</div>' for block in addition_blocks)
    workloads = __create_workload_iterations_report(execution_result)
    description = (_mark_cell_colors(overview) + node_summary + _environment_table(test_info)
                   + additions + _mark_cell_colors(workloads))
    allure.dynamic.description_html(description)
    allure.attach(full_environment + node_html + diagnostic_html + additions + workloads,
                  "description.html", allure.attachment_type.HTML)


def _diagnostics_placeholder(step: str) -> str:
    # Allure preserves abbr on table cells. Without the report plugin the step
    # name still points to the original attachments.
    return f'<table><tr><td abbr="{step}">See {step} in the test steps.</td></tr></table>'


def _produce_warden_checks_report(warden_results: WardenResults, compact: bool = False) -> str:
    """Render the polling result and per-check status table."""
    if warden_results is None:
        return ''

    html = '<h3>Nemesis Orchestrator Warden Checks</h3>'

    # Show polling status
    if not warden_results.poll_success:
        if warden_results.error_message:
            html += (
                f'<p style="color: orange; font-weight: bold;">'
                f'⚠ Warden checks polling did not complete successfully: '
                f'{_escape_html(warden_results.error_message)}</p>'
            )
        else:
            html += (
                '<p style="color: orange; font-weight: bold;">'
                '⚠ Warden checks were not executed</p>'
            )
        if not warden_results.checks:
            return html

    checks = warden_results.checks
    if compact:
        checks = warden_results.get_failed_checks()
        passed = len(warden_results.checks) - len(checks)
        html += f'<p>{passed} passed, {len(checks)} need attention.</p>'
        if not checks:
            return html
    columns = ('Check', 'Status', 'Hosts', 'Violations') if compact else (
        'Check Name', 'Type', 'Status', 'Affected Hosts', 'Violations Count')
    header = ''.join(f'<th>{column}</th>' for column in columns)
    html += (
        '<table border="1" cellpadding="4px" style="border-collapse: collapse; font-size: 13px;">'
        f'<tr style="background-color: #f0f0f0;">{header}</tr>'
    )

    # Sort checks: safety first, then liveness, then orchestrator variants
    type_order = {
        'safety': 0,
        'liveness': 1,
        'orchestrator_safety': 2,
        'orchestrator_liveness': 3,
        'orchestrator': 4,
    }

    sorted_checks = sorted(
        checks.items(),
        key=lambda x: (type_order.get(x[1].check_type, 5), x[0]),
    )
    for name, check in sorted_checks:
        if check.is_ok():
            status_color = '#ccffcc'
            status_text = '✅ ok'
        elif check.is_violation():
            status_color = '#ffcccc'
            status_text = 'Violation'
        elif check.is_error():
            status_color = '#ffffcc'
            status_text = 'Error'
        else:
            status_color = '#ffcccc'
            status_text = f'❌ {_escape_html(check.status)}'

        affected_hosts_str = ', '.join(sorted(check.affected_hosts)) if check.affected_hosts else '—'
        if compact and check.affected_hosts:
            affected_hosts_str = str(len(check.affected_hosts))
        violations_count = len(check.violations)

        # Show full check name — it contains important information
        display_name = name

        # Type badge with color
        check_type = getattr(check, 'check_type', 'safety')
        if check_type == 'liveness':
            type_badge = '<span style="color: #0066cc; font-weight: bold;">liveness</span>'
        elif check_type == 'orchestrator_liveness':
            type_badge = '<span style="color: #0066cc; font-weight: bold;">liveness (cluster)</span>'
        elif check_type == 'orchestrator_safety':
            type_badge = '<span style="color: #006600; font-weight: bold;">safety (cluster)</span>'
        elif check_type == 'orchestrator':
            type_badge = '<span style="color: #666666; font-weight: bold;">orchestrator</span>'
        else:
            type_badge = '<span style="color: #006600; font-weight: bold;">safety</span>'

        type_cell = '' if compact else f'<td>{type_badge}</td>'
        html += (
            f'<tr>'
            f'<td>{_escape_html(display_name)}</td>{type_cell}'
            f'<td style="background-color: {status_color}; text-align: center;">{status_text}</td>'
            f'<td>{_escape_html(affected_hosts_str)}</td>'
            f'<td style="text-align: center;">{violations_count}</td>'
            f'</tr>'
        )

    html += '</table>'

    return html


def _attach_warden_details(warden_results: WardenResults) -> str:
    """Attach diagnostics per check and return collapsible HTML for the standalone report."""
    sections = []
    for name, check in sorted(warden_results.checks.items()):
        messages = list(map(str, check.violations))
        title = f'{name} ({len(messages)} violation(s))'
        if not messages and isinstance(check.details, dict) and check.details.get('error_message'):
            messages = [str(check.details['error_message'])]
            title = f'{name} ({check.status})'
        if not messages:
            continue
        sections.append((title, '\n\n'.join(messages)))

    if not sections:
        return ''
    html = '<h4>Warden diagnostics</h4>'
    with allure.step('Warden diagnostics'):
        for title, body in sections:
            allure.attach(body, title, allure.attachment_type.TEXT)
            html += (f'<details><summary>{_escape_html(title)}</summary>'
                     f'<pre style="white-space: pre-wrap">{_escape_html(body)}</pre></details>')
    return html


def _escape_html(text: str) -> str:
    """Escape HTML special characters in text.

    Args:
        text: Raw text string

    Returns:
        str: HTML-escaped text
    """
    if not text:
        return ''
    return html.escape(text, quote=True)


# Colors for workload status cells
_COLOR_OK = '#ccffcc'
_COLOR_PARTIAL = '#ffffcc'
_COLOR_FAIL = '#ffcccc'
_COLOR_EMPTY = '#f5f5f5'
_COLOR_HEADER = '#f0f0f0'


def _cell_status_color(successful: int, total: int) -> str:
    """Return background color for ok/total cell."""
    if total <= 0:
        return _COLOR_EMPTY
    if successful == total:
        return _COLOR_OK
    if successful == 0:
        return _COLOR_FAIL
    return _COLOR_PARTIAL


def __create_workload_iterations_report(execution_result: StressUtilTestResults) -> str:
    """Create a summary table of workload success per stress type.

    Shows overall ok/total, success rate, host count, and recoverability
    status when present.
    """
    if not execution_result or not execution_result.stress_util_runs:
        return ''

    has_recoverability = execution_result.recoverability_result is not None
    html_parts = ['<div>']

    html_parts.append('<h3>Workload Summary</h3>')
    html_parts.append(
        '<table border="1" cellpadding="4px" style="border-collapse: collapse; font-size: 13px;">'
        f'<tr style="background-color: {_COLOR_HEADER};">'
        '<th>Stress type</th>'
        '<th>Main ok/total</th>'
        '<th>Success rate</th>'
        '<th>Hosts</th>'
    )
    if has_recoverability:
        html_parts.append('<th>Recoverability</th>')
    html_parts.append('</tr>')

    for stress_name, stress_result in execution_result.stress_util_runs.items():
        ok = stress_result.get_successful_runs()
        total = stress_result.get_total_runs()
        rate = f'{(ok / total):.0%}' if total else '—'
        hosts_count = len(stress_result.node_runs)
        color = _cell_status_color(ok, total)
        html_parts.append('<tr>')
        html_parts.append(f'<td>{_escape_html(stress_name)}</td>')
        html_parts.append(
            f'<td style="background-color: {color}; text-align: center;">{ok}/{total}</td>'
        )
        html_parts.append(f'<td style="text-align: center;">{rate}</td>')
        html_parts.append(f'<td style="text-align: center;">{hosts_count}</td>')
        if has_recoverability:
            rec = execution_result.recoverability_result.stress_util_runs.get(stress_name)
            if rec is None:
                html_parts.append(f'<td style="background-color: {_COLOR_EMPTY};">—</td>')
            else:
                rec_ok = rec.get_successful_runs()
                rec_total = rec.get_total_runs()
                rec_color = _cell_status_color(rec_ok, rec_total)
                if rec_total == 0:
                    rec_text = '—'
                elif rec_ok == rec_total:
                    rec_text = f'Recovered ({rec_ok}/{rec_total})'
                elif rec_ok == 0:
                    rec_text = f'All failed ({rec_ok}/{rec_total})'
                else:
                    rec_text = f'Some failed ({rec_ok}/{rec_total})'
                html_parts.append(
                    f'<td style="background-color: {rec_color}; text-align: center;">{rec_text}</td>'
                )
        html_parts.append('</tr>')

    html_parts.append('</table></div>')
    return '\n'.join(html_parts)


def __set_nemesis_dashboard(test_info: dict[str, str], start_time: float, end_time: float) -> None:
    monitoring_start = int((start_time - 120) * 1000)
    monitoring_end = int((end_time + 120) * 1000)
    # monitoring does not show intervals less 1 minute.
    monitoring_addition = 60000 - (monitoring_end - monitoring_start)
    if monitoring_addition > 0:
        monitoring_start -= monitoring_addition
        monitoring_end += monitoring_addition

    nemesis_monitoring = get_external_param('nemesis_dashboard', None)
    if not nemesis_monitoring:
        return
    nemesis_monitoring = nemesis_monitoring.replace('{{', '{').replace('}}', '}')
    test_info['nemesis_dashboard'] = f"<a target='_blank' href='https://{nemesis_monitoring.format(
        start_time=monitoring_start,
        end_time=monitoring_end
    )}'>Nemesis Dashboard</a>"

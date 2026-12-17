from __future__ import annotations
from collections import defaultdict
from html import escape
from html.parser import HTMLParser
from functools import lru_cache
from library.python.resource import resfs_read
import re
import allure
from ydb.tests.olap.lib.ydb_cluster import YdbCluster
from ydb.tests.olap.lib.results_processor import ResultsProcessor
from ydb.tests.olap.lib.workload_result import WorkloadRunResult
from ydb.tests.olap.lib.utils import external_param_is_true, get_allure_report_url, get_ci_version, get_test_tools_version
import os
from urllib.parse import urlencode
from datetime import datetime
from copy import deepcopy
from pytz import timezone
from typing import Any, Optional
import logging


_DESCRIPTION_CSS_RESOURCE = 'ydb/tests/olap/lib/allure-html-plugin/static/styles.css'


@lru_cache(maxsize=1)
def _description_cell_colors() -> frozenset[str]:
    css = resfs_read(_DESCRIPTION_CSS_RESOURCE)
    if css is None:
        raise RuntimeError(f'Missing embedded Allure stylesheet: {_DESCRIPTION_CSS_RESOURCE}')
    css = re.sub(r'/\*.*?\*/', '', css.decode('utf-8'), flags=re.DOTALL)
    selectors = re.findall(r'\b(td|th)\[abbr="bg-([0-9a-fA-F]{6})"\]', css)
    by_tag = {
        tag: {'#' + color.lower() for cell_tag, color in selectors if cell_tag == tag}
        for tag in ('td', 'th')
    }
    colors = frozenset(by_tag['td'] & by_tag['th'])
    if not colors:
        raise ValueError(f'No cell background rules found in {_DESCRIPTION_CSS_RESOURCE}')
    return colors


class _CellColorMarkers(HTMLParser):
    """Keep cell backgrounds through Allure sanitization using allowed abbr attributes."""

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.output = []
        self.row_color = None
        self.table_rows = []

    @staticmethod
    def _background(attrs):
        attrs = dict(attrs)
        backgrounds = re.findall(
            r'(?:^|;)\s*background(?:-color)?\s*:\s*([^;]*)(?=;|$)',
            attrs.get('style') or '',
            flags=re.IGNORECASE,
        )
        color = backgrounds[-1] if backgrounds else attrs.get('bgcolor') or ''
        color = color.strip().lower()
        if not color:
            return None
        if not re.fullmatch(r'#[0-9a-f]{6}', color):
            raise ValueError(f'Unsupported Allure cell background {color!r}; use #RRGGBB')
        if color not in _description_cell_colors():
            raise ValueError(
                f'Allure cell background {color!r} has no td/th rules in '
                f'{_DESCRIPTION_CSS_RESOURCE}; add matching abbr selectors to the stylesheet'
            )
        return color

    def handle_starttag(self, tag, attrs):
        text = self.get_starttag_text()
        if tag == 'table':
            self.table_rows.append(self.row_color)
            self.row_color = None
        elif tag == 'tr':
            self.row_color = self._background(attrs)
        elif tag in ('td', 'th'):
            color = self._background(attrs) or self.row_color
            if color and 'abbr' not in dict(attrs):
                text = text[:-1] + f' abbr="bg-{color[1:]}">'
        self.output.append(text)

    def handle_endtag(self, tag):
        self.output.append(f'</{tag}>')
        if tag == 'tr':
            self.row_color = None
        elif tag == 'table':
            self.row_color = self.table_rows.pop() if self.table_rows else None

    def handle_startendtag(self, tag, attrs):
        self.output.append(self.get_starttag_text())

    def handle_data(self, data):
        self.output.append(data)

    def handle_entityref(self, name):
        self.output.append(f'&{name};')

    def handle_charref(self, name):
        self.output.append(f'&#{name};')

    def handle_comment(self, data):
        self.output.append(f'<!--{data}-->')


def _mark_cell_colors(html: str) -> str:
    parser = _CellColorMarkers()
    parser.feed(html)
    parser.close()
    return ''.join(parser.output)


class NodeErrors:
    def __init__(self, node: YdbCluster.Node, message: str):
        self.node = node
        self.core_hashes: list[tuple[str, str]] = []    # id, aggregated hash
        self.verifies: int = 0
        self.sanitizer_errors: int = 0
        self.sanitizer_output: str = None
        self.was_oom: bool = False
        self.message: str = message


def _monitoring_urls(start_time: float, end_time: float, database: str) -> dict[str, str]:
    monitoring_start = int((start_time) * 1000)
    monitoring_end = int((end_time) * 1000)
    database = '/' + database
    # monitoring does not show intervals less 1 minute.
    monitoring_addition = 60000 - (monitoring_end - monitoring_start)
    if monitoring_addition > 0:
        monitoring_start -= monitoring_addition
        monitoring_end += monitoring_addition

    return {
        monitoring.caption: monitoring.url.format(
            database=database,
            start_time=monitoring_start,
            end_time=monitoring_end
        )
        for monitoring in YdbCluster.get_monitoring_urls()
    }


def _set_monitoring(test_info: dict[str, str], start_time: float, end_time: float) -> None:
    urls = _monitoring_urls(start_time, end_time, test_info.get('database', '*'))
    if len(urls) > 0:
        test_info['monitoring'] = ', '.join([
            f"<a target='_blank' href='{url}'> {caption} </a>"
            for caption, url in urls.items()
        ])


def _coredumps_url(start_time: float, end_time: float, cluster_name: str) -> str:
    tz = timezone('Europe/Moscow')
    params = urlencode([
        ('filter', f'program_type=kikimr; @cluster_name={cluster_name}'),
        ('since_ts', datetime.fromtimestamp(start_time, tz).isoformat()),
        ('till_ts', datetime.fromtimestamp(end_time, tz).isoformat()),
    ])
    return f'https://coredumps.yandex-team.ru/v3/cores?{params}'


def _set_coredumps(test_info: dict[str, str], start_time: float, end_time: float) -> None:
    test_info['coredumps'] = f"<a target='_blank' href='{_coredumps_url(start_time, end_time, test_info['name'])}'>link</a>"


def _set_node_errors(node_errors: list[NodeErrors]) -> str:
    if len(node_errors) == 0:
        return ''
    html = '<h3>Node Errors</h3>'
    html += '<table border="1" cellpadding="4px"><tr><th>Node</th><th>Problems</th><th>Core dumps</th></tr>'
    host_errors = defaultdict(lambda: defaultdict(lambda: ''))
    host_cores = defaultdict(lambda: '')

    reported_sanitizer = set()

    for node in node_errors:
        problems = ''
        if node.was_oom:
            host_errors[node.node.host]['oom'] = 'OOM'
        if node.verifies:
            host_errors[node.node.host]['verify'] = f'VERIFIES: {node.verifies}'
        if node.sanitizer_errors and node.node.host not in reported_sanitizer:
            host_errors[node.node.host]['sanitizer'] = f'SANitizer: {node.sanitizer_errors}'
            reported_sanitizer.add(node.node.host)

        for core_info in node.core_hashes:
            core_id = core_info[0]
            core_hash = core_info[1]

            core_version = 'v2'
            if len(core_info) == 3:
                core_version = core_info[2]

            color = hex(0xFF0000 + hash(str(core_hash)) % 0xFFFF).split('x')[-1]
            if core_version == 'v2':
                host_cores[node.node.host] += f'{node.node.slot.split(' @ ')[0]} - \
    <a target="_blank" href="https://coredumps.yandex-team.ru/core_trace?core_id={core_id}" style="background-color: #{color}">{core_hash}</a></br>'
            elif core_version == 'v3':
                host_cores[node.node.host] += f'{node.node.slot.split(' @ ')[0]} - \
    <a target="_blank" href="https://coredumps.yandex-team.ru/v3/cores/{core_id}" style="background-color: #{color}">{core_hash}</a></br>'
            else:
                host_cores[node.node.host] += f'{node.node.slot.split(" @ ")[0]} - <div style="background-color: #{color}">{core_hash}</div></br>'
    for host in sorted(host_errors.keys() | host_cores.keys()):
        problems = host_errors[host]
        html += '<tr>'
        html += f'<td>{host}</td>'
        html += f'<td>{'<br/>'.join(problems.values())}</td>'
        html += f'<td>{host_cores[host]}</td>'
        html += '</tr>'
    html += '</table>'
    return html


def _produce_verify_report(verify_errors) -> str:
    if not verify_errors or len(verify_errors) == 0:
        return ''
    html = '<h4>Verifies Errors</h4>'

    for verify, verify_info in verify_errors.items():
        html += f'<details style="margin-bottom: 15px"><summary style="display: list-item">{verify}</summary>'
        html += '<table border="1" cellpadding="2px" style="margin-top: 5px"><tr><th>Node</th><th>VERIFY failed times</th></tr>'
        for host, triggered_times in verify_info['hosts_count'].items():
            html += f'<tr bgcolor="{'#90EE90' if triggered_times == 0 else '#FA8072'}"><td>{host}</td><td>{triggered_times}</td></tr>'
        html += f'</table><br/><code>{''.join(verify_info['full_trace']).replace('\n', '<br/>')}</code></details>'
    return html


def _produce_sanitizer_report(node_errors: list[NodeErrors]) -> str:
    if not node_errors or len(node_errors) == 0:
        return ''
    html = '<h4>Sanitizer Errors</h4>'

    reported_hosts = set()

    for node_error in node_errors:
        host = node_error.node.host
        if host not in reported_hosts and node_error.sanitizer_output is not None:
            html += f'<details style="margin-bottom: 15px"><summary style="display: list-item">Sanitizer output at {host}</summary>'
            html += f'<code>{node_error.sanitizer_output.replace('\n', '<br/>')}</code></details>'
            reported_hosts.add(host)
    return html


def _attach_sanitizer_outputs(node_errors: list[NodeErrors]):
    if not node_errors or len(node_errors) == 0:
        return ''

    reported_hosts = set()
    for node_error in node_errors:
        host = node_error.node.host
        if host not in reported_hosts and node_error.sanitizer_output:
            allure.attach(node_error.sanitizer_output, f"SAN output for {host}", allure.attachment_type.TEXT)
            reported_hosts.add(host)


def _results_plot_url(suite: str, test: str, refference_set: str) -> Optional[str]:
    if not ResultsProcessor.send_results:
        return None
    params = urlencode({
        'tab': 'o8',
        'suite_b2rp': suite,
        'test_ehyw': test,
        'db_fmdl': ResultsProcessor.get_cluster_id(),
        'cluster_dufr': refference_set
    })
    return f'https://datalens.yandex-team.ru/iqnd4b1miaz27-testy-ydb?{params}'


def _set_results_plot(test_info: dict[str, str], suite: str, test: str, refference_set: str) -> None:
    url = _results_plot_url(suite, test, refference_set)
    if url is not None:
        test_info['results_plot'] = f"<a target='_blank' href='{url}'>link</a>"


def _set_logs_command(test_info: dict[str, str], start_time: float, end_time: float):
    hosts = []
    for node in YdbCluster.get_cluster_nodes():
        if node.role == YdbCluster.Node.Role.STORAGE:
            hosts.append(node.host)
    hosts_cmd = ' '.join([f'-H {h}' for h in hosts])
    tz = timezone('Europe/Moscow')
    start = datetime.fromtimestamp(start_time, tz)
    end = datetime.fromtimestamp(end_time, tz)
    start_short = start.strftime('%Y-%m-%d %H:%M:%S')
    end_short = end.strftime('%Y-%m-%d %H:%M:%S')
    start_iso = start.isoformat()
    end_iso = end.isoformat()
    time_cmd = f'-S "{start_short}" -U "{end_short}"'
    time_cmd_iso = f'-S "{start_iso}" -U "{end_iso}"'
    not_ask_for_key = '-x \"-o UserKnownHostsFile=/dev/null -o StrictHostKeyChecking=no\"'

    cmd = f"parallel-ssh {hosts_cmd} -i {not_ask_for_key} 'ulimit -n 100500;unified_agent select {time_cmd_iso} -s kikimr' 2>/dev/null 1> kikimr.log"
    dmesg_cmd = f"parallel-ssh {hosts_cmd} -i {not_ask_for_key} 'sudo journalctl -k {time_cmd} --grep ydb' 2>/dev/null 1> journalctrl.log"
    test_info['kikimr_log'] = f'<details><code>{cmd}</code></details>'
    test_info['kernel_log'] = f'<details><code>{dmesg_cmd}</code></details>'


def __create_iterations_table(result: WorkloadRunResult = None, node_errors: list[NodeErrors] = [], workload_params: dict = None, use_node_subcols: bool = False) -> str:
    """
    Создает HTML таблицу с информацией об итерациях workload

    Args:
        result: WorkloadRunResult с информацией об итерациях
        node_errors: Список ошибок нод для подсчета cores и OOM
        workload_params: Параметры запуска workload для отображения в заголовке
        use_node_subcols: Использовать ли подколонки для каждой ноды (workload status и node status)

    Returns:
        str: HTML таблица
    """
    # Если запрошен формат с подколонками для нод, используем новую реализацию
    if use_node_subcols:
        return __create_iterations_table_with_node_subcols(result, node_errors, workload_params)

    # Оригинальная реализация таблицы
    def __get_node_issue_info(node_error: NodeErrors) -> tuple[str, str, bool]:
        """Возвращает информацию о проблемах ноды: (цвет, значение, критичность)"""
        issues = []
        has_issues = False
        has_critical_issues = False

        # Проверяем основные проблемы (рестарт, падение)
        if node_error.message and node_error.message not in ['diagnostic info collected']:
            issues.append(node_error.message.replace('was ', '').replace('is ', ''))
        # Добавляем cores если есть (критичная проблема)
        if node_error.core_hashes:
            issues.append(f"cores:{len(node_error.core_hashes)}")
        # Добавляем oom если есть (критичная проблема)
        if node_error.was_oom:
            issues.append("oom")
        if node_error.verifies:
            issues.append(f"verifies:{node_error.verifies}")
        if node_error.sanitizer_errors:
            issues.append(f"SAN errors:{node_error.sanitizer_errors}")
        has_critical_issues = node_error.was_oom or node_error.core_hashes or node_error.verifies or node_error.sanitizer_errors
        has_issues = len(issues) > 0

        if has_issues:
            # Красный только для критичных проблем (cores/oom)
            # Зеленый для обычных проблем (restarted/down)
            color = "#ffcccc" if has_critical_issues else "#ccffcc"
            value = ", ".join(issues) if issues else "issues"
        else:
            color = "#ccffcc"  # Зеленый
            value = "ok"

        return color, value, has_critical_issues

    def __get_aggregated_cores_oom():
        """Возвращает агрегированную информацию по cores и oom"""
        total_cores = sum(len(node_error.core_hashes) for node_error in node_errors)
        total_ooms = sum(1 for node_error in node_errors if node_error.was_oom)

        # Колонка Cores
        cores_color = "#ffcccc" if total_cores > 0 else "#ccffcc"
        cores_value = str(total_cores)

        # Колонка OOM
        oom_color = "#ffcccc" if total_ooms > 0 else "#ccffcc"
        oom_value = str(total_ooms)

        return cores_color, cores_value, oom_color, oom_value

    def __add_node_columns(unique_nodes, node_info_map, nodes_shown=None, is_first_iteration=True) -> str:
        """Добавляет колонки для хостов в строку таблицы"""
        columns_html = ""

        if unique_nodes:
            # Показываем колонки для каждого хоста
            for host in unique_nodes:
                node_error = node_info_map.get(host)
                if not node_error:
                    # Если нет информации о хосте - показываем "ok"
                    columns_html += "<td style='background-color: #ccffcc;'>ok</td>"
                    continue

                # Показываем проблемы с хостом только в первой итерации
                show_node_issues = (nodes_shown is None or host not in nodes_shown or is_first_iteration)

                if show_node_issues and is_first_iteration:
                    color, value, _ = __get_node_issue_info(node_error)
                    if nodes_shown is not None:
                        nodes_shown.add(host)
                else:
                    color, value = "#ccffcc", "ok"

                columns_html += f"<td style='background-color: {color};'>{value}</td>"
        else:
            # Показываем агрегированные колонки Cores и OOM
            cores_color, cores_value, oom_color, oom_value = __get_aggregated_cores_oom()
            columns_html += f"<td style='background-color: {cores_color};'>{cores_value}</td>"
            columns_html += f"<td style='background-color: {oom_color};'>{oom_value}</td>"

        return columns_html

    # Собираем информацию о нодах, группируя по хостам
    node_info_map = {}  # host -> NodeErrors (объединенная информация по хосту)

    # Группируем node_errors по хостам и объединяем информацию
    for node_error in node_errors:
        host_key = node_error.node.host
        # Если для хоста уже есть запись, объединяем информацию
        if host_key in node_info_map:
            existing = node_info_map[host_key]
            # Объединяем cores
            existing.core_hashes.extend(node_error.core_hashes)
            # OOM на уровне хоста - если хотя бы одна нода сообщила об OOM
            existing.was_oom = existing.was_oom or node_error.was_oom
            # Объединяем сообщения
            if node_error.message and node_error.message not in existing.message:
                if existing.message:
                    existing.message += f", {node_error.message}"
                else:
                    existing.message = node_error.message
        else:
            node_info_map[host_key] = node_error

    # Получаем ноды для колонок (автоматически)
    try:
        all_cluster_nodes = YdbCluster.get_cluster_nodes(db_only=True)
        # Добавляем отладочную информацию о всех нодах
        logging.info(f"All nodes before filtering: {[(node.slot, node.role) for node in all_cluster_nodes]}")
        # Для отладки - показываем все ноды кластера вместо фильтрации только storage
        # all_cluster_nodes = [node for node in all_cluster_nodes if node.role == YdbCluster.Node.Role.STORAGE]

        # Группируем ноды по хостам (как в логике получения cores/OOM)
        hosts_to_nodes = {}
        for node in all_cluster_nodes:
            if node.host not in hosts_to_nodes:
                hosts_to_nodes[node.host] = []
            hosts_to_nodes[node.host].append(node)

        # Для каждого хоста берем первую ноду в качестве представителя
        # (cores и OOM привязаны к хосту, а не к конкретной ноде)
        unique_hosts = sorted(hosts_to_nodes.keys())
        host_representatives = {host: hosts_to_nodes[host][0] for host in unique_hosts}

        all_node_slots = unique_hosts  # Используем хосты как идентификаторы колонок
        unique_nodes = sorted(all_node_slots)
        all_cluster_nodes = list(host_representatives.values())  # Представители хостов

        logging.info(f"Auto-discovered hosts (all roles): {len(unique_hosts)} hosts from {sum(len(nodes) for nodes in hosts_to_nodes.values())} total nodes")
        logging.info(f"Host to nodes mapping: {[(host, len(nodes)) for host, nodes in hosts_to_nodes.items()]}")
    except Exception as e:
        # Если не можем получить ноды - показываем агрегированные колонки
        unique_nodes = []
        all_cluster_nodes = []
        logging.warning(f"Failed to get cluster nodes, will show aggregated columns: {e}")

    # Дополняем node_info_map пустыми записями для хостов без ошибок
    for node in all_cluster_nodes:
        host_key = node.host  # Используем хост как ключ
        if host_key not in node_info_map:
            # Создаем пустую запись для хоста без проблем
            node_info_map[host_key] = type('NodeError', (), {
                'node': node,
                'message': '',
                'verifies': 0,
                'sanitizer_errors': 0,
                'sanitizer_output': None,
                'core_hashes': [],
                'was_oom': False
            })()

    # Формируем информацию о параметрах workload для заголовка
    params_info = ""
    if workload_params:
        params_list = []
        for key, value in workload_params.items():
            params_list.append(f"{key}: {value}")
        if params_list:
            params_info = (
                "<div style='margin-bottom: 10px; padding: 5px; background-color: #f5f5f5; "
                "border: 1px solid #ddd;'><strong>Workload Parameters:</strong> "
                f"{', '.join(params_list)}</div>")

    # Создаем заголовок таблицы
    table_html = f"""
    {params_info}
    <table border='1' cellpadding='2px' style='border-collapse: collapse; font-size: 12px;'>
        <tr style='background-color: #f0f0f0;'>
            <th>Iter</th><th>Status</th><th>Dur(s)</th>"""

    # Добавляем колонки для каждого хоста или агрегированные колонки
    if unique_nodes:
        # Если есть конкретные хосты - показываем колонки для каждого хоста
        for host in unique_nodes:
            table_html += f"<th>{host}</th>"
    else:
        # Если хостов нет - показываем агрегированные колонки Cores и OOM
        table_html += "<th>Cores</th><th>OOM</th>"

    table_html += """
        </tr>
    """

    # Если result None или нет iterations, создаем пустую таблицу с информацией
    if not result or not result.iterations:
        # Создаем строку с placeholder
        table_html += """
            <tr>
                <td>-</td>
                <td style='background-color: #f0f0f0;'>no data</td>
                <td style='background-color: #f0f0f0;'>N/A</td>"""

        # Добавляем колонки для хостов
        table_html += __add_node_columns(unique_nodes, node_info_map, is_first_iteration=True)

        table_html += """
            </tr>
        </table>
        """

        return table_html

    # Добавляем строки для каждой итерации
    iterations = sorted(result.iterations.keys())
    nodes_shown = set()  # Отслеживаем, для каких хостов уже показали проблемы

    for i, iteration_num in enumerate(iterations):
        iteration = result.iterations[iteration_num]
        is_first_iteration = (i == 0)

        # Упрощенная логика статуса workload
        if hasattr(iteration, 'error_message') and iteration.error_message:
            # Проверяем, содержит ли ошибка информацию о timeout
            error_msg_lower = iteration.error_message.lower()
            if ("timeout" in error_msg_lower or "timed out" in error_msg_lower or "command timed out" in error_msg_lower):
                workload_color = "#ffffcc"  # Светло-желтый
                workload_value = "timeout"
            else:
                workload_color = "#ffffcc"  # Светло-желтый
                workload_value = "warning"
        else:
            workload_color = "#ccffcc"  # Светло-зеленый
            workload_value = "ok"

        # Получаем продолжительность итерации
        duration = getattr(iteration, 'time', 0)
        if duration:
            duration_str = f"{duration:.1f}"
            duration_color = "#f0f0f0"  # Нейтральный серый
        else:
            duration_str = "N/A"
            duration_color = "#ffffcc"  # Светло-желтый для неизвестных значений

        # Добавляем строку таблицы
        table_html += f"""
            <tr>
                <td>{iteration_num}</td>
                <td style='background-color: {workload_color};'>{workload_value}</td>
                <td style='background-color: {duration_color};'>{duration_str}</td>"""

        # Добавляем колонки для хостов
        table_html += __add_node_columns(unique_nodes, node_info_map, nodes_shown, is_first_iteration)

        table_html += """
            </tr>"""

    table_html += """
    </table>
    """

    return table_html


def __create_iterations_table_with_node_subcols(result: WorkloadRunResult = None, node_errors: list[NodeErrors] = [], workload_params: dict = None) -> str:
    """
    Создает HTML таблицу с информацией об итерациях workload с подколонками для каждой ноды

    Args:
        result: WorkloadRunResult с информацией об итерациях
        node_errors: Список ошибок нод для подсчета cores и OOM
        workload_params: Параметры запуска workload для отображения в заголовке

    Returns:
        str: HTML таблица с подколонками для каждой ноды
    """
    def __get_node_issue_info(node_error: NodeErrors) -> tuple[str, str, bool]:
        """Возвращает информацию о проблемах ноды: (цвет, значение, критичность)"""
        issues = []
        has_issues = False
        has_critical_issues = False

        # Проверяем основные проблемы (рестарт, падение)
        if node_error.message and node_error.message not in ['diagnostic info collected']:
            issues.append(node_error.message.replace('was ', '').replace('is ', ''))
        # Добавляем cores если есть (критичная проблема)
        if node_error.core_hashes:
            issues.append(f"cores:{len(node_error.core_hashes)}")
        # Добавляем oom если есть (критичная проблема)
        if node_error.was_oom:
            issues.append("oom")
        if node_error.verifies:
            issues.append(f"verifies: {node_error.verifies}")
        if node_error.sanitizer_errors:
            issues.append(f"SAN errors:{node_error.sanitizer_errors}")
        has_critical_issues = node_error.was_oom or node_error.core_hashes or node_error.verifies or node_error.sanitizer_errors
        has_issues = len(issues) > 0

        if has_issues:
            # Красный только для критичных проблем (cores/oom)
            # Зеленый для обычных проблем (restarted/down)
            color = "#ffcccc" if has_critical_issues else "#ccffcc"
            value = ", ".join(issues) if issues else "issues"
        else:
            color = "#ccffcc"  # Зеленый
            value = "ok"

        return color, value, has_critical_issues

    def __get_workload_status(iteration) -> tuple[str, str]:
        """Возвращает статус workload: (цвет, значение)"""
        if hasattr(iteration, 'error_message') and iteration.error_message:
            # Проверяем, содержит ли ошибка информацию о timeout
            error_msg_lower = iteration.error_message.lower()
            if ("timeout" in error_msg_lower or "timed out" in error_msg_lower or "command timed out" in error_msg_lower):
                return "#ffffcc", "timeout"  # Светло-желтый
            else:
                return "#ffffcc", "warning"  # Светло-желтый
        else:
            return "#ccffcc", "ok"  # Светло-зеленый

    # Собираем информацию о нодах, группируя по хостам
    node_info_map = {}  # host -> NodeErrors (объединенная информация по хосту)

    # Группируем node_errors по хостам и объединяем информацию
    for node_error in node_errors:
        host_key = node_error.node.host
        # Если для хоста уже есть запись, объединяем информацию
        if host_key in node_info_map:
            existing = node_info_map[host_key]
            # Объединяем cores
            existing.core_hashes.extend(node_error.core_hashes)
            # OOM на уровне хоста - если хотя бы одна нода сообщила об OOM
            existing.was_oom = existing.was_oom or node_error.was_oom
            # Объединяем сообщения
            if node_error.message and node_error.message not in existing.message:
                if existing.message:
                    existing.message += f", {node_error.message}"
                else:
                    existing.message = node_error.message
        else:
            node_info_map[host_key] = node_error

    # Получаем ноды для колонок (автоматически)
    try:
        all_cluster_nodes = YdbCluster.get_cluster_nodes(db_only=True)
        # Добавляем отладочную информацию о всех нодах
        logging.info(f"All nodes before filtering: {[(node.slot, node.role) for node in all_cluster_nodes]}")

        # Группируем ноды по хостам
        hosts_to_nodes = {}
        for node in all_cluster_nodes:
            if node.host not in hosts_to_nodes:
                hosts_to_nodes[node.host] = []
            hosts_to_nodes[node.host].append(node)

        # Для каждого хоста берем первую ноду в качестве представителя
        unique_hosts = sorted(hosts_to_nodes.keys())
        host_representatives = {host: hosts_to_nodes[host][0] for host in unique_hosts}

        all_node_slots = unique_hosts  # Используем хосты как идентификаторы колонок
        unique_nodes = sorted(all_node_slots)
        all_cluster_nodes = list(host_representatives.values())  # Представители хостов

        logging.info(f"Auto-discovered hosts (all roles): {len(unique_hosts)} hosts from {sum(len(nodes) for nodes in hosts_to_nodes.values())} total nodes")
        logging.info(f"Host to nodes mapping: {[(host, len(nodes)) for host, nodes in hosts_to_nodes.items()]}")
    except Exception as e:
        # Если не можем получить ноды - используем пустой список
        unique_nodes = []
        all_cluster_nodes = []
        logging.warning(f"Failed to get cluster nodes: {e}")

    # Дополняем node_info_map пустыми записями для хостов без ошибок
    for node in all_cluster_nodes:
        host_key = node.host  # Используем хост как ключ
        if host_key not in node_info_map:
            # Создаем пустую запись для хоста без проблем
            node_info_map[host_key] = type('NodeError', (), {
                'node': node,
                'message': '',
                'verifies': 0,
                'sanitizer_errors': 0,
                'sanitizer_output': None,
                'core_hashes': [],
                'was_oom': False
            })()

    # Формируем информацию о параметрах workload для заголовка
    params_info = ""
    if workload_params:
        params_list = []
        for key, value in workload_params.items():
            params_list.append(f"{key}: {value}")
        if params_list:
            params_info = (
                "<div style='margin-bottom: 10px; padding: 5px; background-color: #f5f5f5; "
                "border: 1px solid #ddd;'><strong>Workload Parameters:</strong> "
                f"{', '.join(params_list)}</div>")

    # Создаем заголовок таблицы с подколонками для каждой ноды
    table_html = f"""
    {params_info}
    <table border='1' cellpadding='2px' style='border-collapse: collapse; font-size: 12px;'>
        <tr style='background-color: #f0f0f0;'>
            <th rowspan="2">Iter</th>
            <th rowspan="2">Dur(s)</th>
    """

    # Добавляем объединенные колонки для каждого хоста
    if unique_nodes:
        for host in unique_nodes:
            table_html += f'<th colspan="2">{host}</th>'
    else:
        # Если нет нод, добавляем агрегированные колонки
        table_html += '<th colspan="2">Aggregated</th>'

    table_html += """
        </tr>
        <tr style='background-color: #f0f0f0;'>
    """

    # Добавляем подколонки Workload и Node для каждого хоста
    if unique_nodes:
        for _ in unique_nodes:
            table_html += '<th>Workload</th><th>Node</th>'
    else:
        # Если нет нод, добавляем агрегированные подколонки
        table_html += '<th>Cores</th><th>OOM</th>'

    table_html += """
        </tr>
    """

    # Если result None или нет iterations, создаем пустую таблицу с информацией
    if not result or not result.iterations:
        # Создаем строку с placeholder
        table_html += """
            <tr>
                <td>-</td>
                <td style='background-color: #f0f0f0;'>N/A</td>
        """

        # Добавляем пустые ячейки для каждой ноды
        if unique_nodes:
            for host in unique_nodes:
                node_error = node_info_map.get(host)
                if node_error:
                    node_color, node_value, _ = __get_node_issue_info(node_error)
                else:
                    node_color, node_value = "#ccffcc", "ok"

                table_html += f"""
                    <td style='background-color: #f0f0f0;'>-</td>
                    <td style='background-color: {node_color};'>{node_value}</td>
                """
        else:
            # Если нет нод, добавляем агрегированные ячейки
            table_html += """
                <td style='background-color: #ccffcc;'>0</td>
                <td style='background-color: #ccffcc;'>0</td>
            """

        table_html += """
            </tr>
        </table>
        """

        return table_html

    # Анализируем итерации и группируем их по iteration_num
    iteration_groups = {}

    # Извлекаем информацию о iteration_num из дополнительной статистики итераций
    for iteration_num, iteration in result.iterations.items():
        iter_num = None
        node_host = None

        # Проверяем, есть ли у итерации имя с информацией об итерации и ноде
        if hasattr(iteration, 'name') and iteration.name:
            # Извлекаем iteration_num из имени итерации
            name_parts = iteration.name.split('_')
            # Ищем "iter_X" в имени
            for i, part in enumerate(name_parts):
                if part == "iter" and i + 1 < len(name_parts):
                    try:
                        iter_num = int(name_parts[i + 1])
                        break
                    except (ValueError, IndexError):
                        pass

            # Извлекаем node_host из имени итерации
            for host in unique_nodes:
                if host in iteration.name:
                    node_host = host
                    break

        # Проверяем, есть ли статистика в итерации
        if hasattr(iteration, 'stats') and iteration.stats:
            # Ищем информацию о iteration_num и node_host в статистике
            for stat_key, stat_value in iteration.stats.items():
                if isinstance(stat_value, dict):
                    # Проверяем iteration_info
                    if stat_key == 'iteration_info':
                        if 'iteration_num' in stat_value:
                            iter_num = stat_value['iteration_num']
                        if 'node_host' in stat_value:
                            node_host = stat_value['node_host']
                    # Для обратной совместимости проверяем chunk_info
                    elif stat_key == 'chunk_info':
                        if 'chunk_num' in stat_value:
                            iter_num = stat_value['chunk_num']
                        if 'node_host' in stat_value:
                            node_host = stat_value['node_host']
                    # Проверяем другие поля
                    if 'iteration_num' in stat_value:
                        iter_num = stat_value['iteration_num']
                    elif 'chunk_num' in stat_value:  # Для обратной совместимости
                        iter_num = stat_value['chunk_num']
                    if 'node_host' in stat_value:
                        node_host = stat_value['node_host']

        # Если все еще нет iter_num, используем iteration_num
        if iter_num is None:
            iter_num = iteration_num

        # Если все еще нет node_host и у нас есть уникальные ноды и их столько же, сколько итераций
        if node_host is None and unique_nodes and len(unique_nodes) == len(result.iterations):
            # Используем ноду по индексу итерации
            try:
                node_idx = (iteration_num - 1) % len(unique_nodes)
                node_host = unique_nodes[node_idx]
            except IndexError:
                pass

        # Добавляем информацию в структуру iteration_groups
        if iter_num not in iteration_groups:
            iteration_groups[iter_num] = {
                'duration': getattr(iteration, 'time', 0),
                'nodes': {}
            }

        if node_host:
            iteration_groups[iter_num]['nodes'][node_host] = {
                'iteration': iteration,
                'status': __get_workload_status(iteration)
            }

    # Если не удалось извлечь iter_num, создаем искусственную группировку
    if not iteration_groups:
        # Группируем итерации по номеру (предполагая, что это разные ноды одной итерации)
        iteration_groups[1] = {
            'duration': max([getattr(iteration, 'time', 0) for iteration in result.iterations.values()], default=0),
            'nodes': {}
        }

        for iteration_num, iteration in result.iterations.items():
            # Если у нас есть столько же итераций, сколько нод, предполагаем что каждая итерация - это отдельная нода
            if len(result.iterations) == len(unique_nodes) and iteration_num <= len(unique_nodes):
                node_host = unique_nodes[iteration_num - 1]
                iteration_groups[1]['nodes'][node_host] = {
                    'iteration': iteration,
                    'status': __get_workload_status(iteration)
                }

    # Добавляем строки для каждой итерации
    for iter_num in sorted(iteration_groups.keys()):
        iter_info = iteration_groups[iter_num]

        # Получаем продолжительность итерации
        duration = iter_info['duration']

        # Проверяем, есть ли фактическое время выполнения в статистике
        actual_duration = None
        for node_info in iter_info['nodes'].values():
            if 'iteration' in node_info and hasattr(node_info['iteration'], 'stats'):
                for stat_key, stat_value in node_info['iteration'].stats.items():
                    if isinstance(stat_value, dict) and stat_key == 'iteration_info' and 'actual_execution_time' in stat_value:
                        actual_duration = stat_value['actual_execution_time']
                        break
                if actual_duration is not None:
                    break

        # Если нашли фактическое время, используем его вместо planned
        if actual_duration is not None:
            duration_str = f"{actual_duration:.1f}"
            duration_color = "#e0f0e0"  # Светло-зеленый для фактического времени
        elif duration:
            duration_str = f"{duration:.1f}"
            duration_color = "#f0f0f0"  # Нейтральный серый для планового времени
        else:
            duration_str = "N/A"
            duration_color = "#ffffcc"  # Светло-желтый для неизвестных значений

        # Добавляем строку таблицы
        table_html += f"""
            <tr>
                <td>{iter_num}</td>
                <td style='background-color: {duration_color};'>{duration_str}</td>
        """

        # Добавляем ячейки для каждой ноды
        if unique_nodes:
            for host in unique_nodes:
                # Получаем статус workload для этой ноды и итерации
                node_info = iter_info['nodes'].get(host, {})
                if node_info:
                    workload_color, workload_value = node_info['status']
                else:
                    workload_color, workload_value = "#f0f0f0", "-"

                # Получаем статус ноды
                node_error = node_info_map.get(host)
                if node_error:
                    node_color, node_value, _ = __get_node_issue_info(node_error)
                else:
                    node_color, node_value = "#ccffcc", "ok"

                table_html += f"""
                    <td style='background-color: {workload_color};'>{workload_value}</td>
                    <td style='background-color: {node_color};'>{node_value}</td>
                """

        else:
            # Если нет нод, добавляем агрегированные ячейки
            cores_count = sum(len(node_error.core_hashes) for node_error in node_errors)
            oom_count = sum(1 for node_error in node_errors if node_error.was_oom)

            cores_color = "#ffcccc" if cores_count > 0 else "#ccffcc"
            oom_color = "#ffcccc" if oom_count > 0 else "#ccffcc"

            table_html += f"""
                <td style='background-color: {cores_color};'>{cores_count}</td>
                <td style='background-color: {oom_color};'>{oom_count}</td>
            """

        table_html += """
            </tr>
        """

    table_html += """
    </table>
    """

    return table_html


def time_interval_str(start, end):
    return (
        f"{datetime.fromtimestamp(start).strftime('%a %d %b %y %H:%M:%S')} - "
        f"{datetime.fromtimestamp(end).strftime('%H:%M:%S')}"
    )


def get_environment_info() -> dict[str, Any]:
    """Информация о кластере и CI, не зависящая от конкретного теста.

    Значения - без HTML-разметки, пригодны и для отчёта, и для сериализации.
    """
    result = deepcopy(YdbCluster.get_cluster_info())
    result['ci_version'] = get_ci_version()
    # Prefer resolved CI tools revision (test_version → main/pr/sha) over local VCS fallback.
    result['test_tools_version'] = get_test_tools_version()
    ci_launch_url = os.getenv('CI_LAUNCH_URL') or ''
    if ci_launch_url:
        result['ci_launch_url'] = ci_launch_url
    report_url = get_allure_report_url()
    if report_url is not None:
        result['report_url'] = report_url
    result['table_path'] = YdbCluster.get_tables_path()
    db = result['database']
    result['db_admin'] = (
        f'{YdbCluster._get_service_url()}/monitoring/tenant?'
        f'schema=/{db}/{YdbCluster.get_tables_path()}&tenantPage=query'
        f'&diagnosticsTab=nodes&name=/{db}'
    )
    return result


def get_test_info(suite: str, test: str, start_time: float, end_time: float, refference_set: str = '') -> dict[str, Any]:
    """Информация о конкретном прогоне теста: всё, что зависит от его времени.

    Значения - без HTML-разметки, пригодны и для отчёта, и для сериализации.
    """
    cluster_info = YdbCluster.get_cluster_info()
    result: dict[str, Any] = {'time': time_interval_str(start_time, end_time)}
    monitoring = _monitoring_urls(start_time, end_time, cluster_info['database'])
    if monitoring:
        result['monitoring'] = monitoring
    result['coredumps'] = _coredumps_url(start_time, end_time, cluster_info['name'])
    results_plot = _results_plot_url(suite, test, refference_set)
    if results_plot is not None:
        result['results_plot'] = results_plot
    return result


def allure_test_description(
    suite: str,
    test: str,
    start_time: float,
    end_time: float,
    addition_table_strings: Optional[dict[str, Any]] = None,
    attachments: tuple[str, str, allure.attachment_type] = None,
    refference_set: str = '',
    node_errors: list[NodeErrors] = None,
    verify_errors=None,
    workload_result=None,
    workload_params: dict = None,
    use_node_subcols: bool = False,
    addition_blocks: list[str] = [],
):
    if addition_table_strings is None:
        addition_table_strings = {}
    if attachments is None:
        attachments = []
    if node_errors is None:
        node_errors = []

    def _pretty_str(s):
        return ' '.join(s.split('_')).capitalize()

    allure.dynamic.title(f'{suite}.{test}')
    for body, name, type in attachments:
        allure.attach(body, name, type)

    test_info = get_environment_info()
    if 'ci_launch_url' in test_info:
        test_info['ci_launch_url'] = (
            f"<a target='_blank' href='{test_info['ci_launch_url']}'>arcadia run</a>"
        )
    if 'report_url' in test_info:
        test_info['report_url'] = (
            f"<a target='_blank' href='{test_info['report_url']}'>allure report</a>"
        )
    service_url = YdbCluster._get_service_url()
    test_info['db_admin'] = f"<a target='_blank' href='{test_info['db_admin']}'>{service_url}</a>"
    test_info.update(addition_table_strings)

    _set_monitoring(test_info, start_time, end_time)
    _set_coredumps(test_info, start_time, end_time)
    _set_results_plot(test_info, suite, test, refference_set)
    _set_logs_command(test_info, start_time, end_time)

    test_info['time'] = time_interval_str(start_time, end_time)
    table_strings = '\n'.join([f'<tr><td>{_pretty_str(k)}</td><td>{v}</td></tr>' for k, v in test_info.items()])
    html = f'''<table border='1' cellpadding='4px'><tbody>
        {table_strings}
        </tbody></table>
    '''

    description_body_start = len(html)
    html += _set_node_errors(node_errors)
    html += _produce_verify_report(verify_errors)
    logs_in_html = external_param_is_true('save_san_logs_in_html')
    if logs_in_html:
        html += _produce_sanitizer_report(node_errors)
    else:
        _attach_sanitizer_outputs(node_errors)
    html += '\n'.join([f'<div>\n{b}\n</div>\n\n' for b in addition_blocks])

    iterations_table = __create_iterations_table(workload_result, node_errors, workload_params, use_node_subcols)
    logging.info(f"iterations_table created, length: {len(iterations_table) if iterations_table else 0}")
    if iterations_table:
        html += f'''
        <h3>Workload Iterations</h3>
        {iterations_table}
        '''
        logging.info("Added iterations table to description HTML")
    else:
        logging.warning("iterations_table is empty, not adding to HTML")

    # Keep the original styled document as an attachment for comparison.
    description_info = dict(test_info)
    with allure.step('Артефакты'):
        for key in ('kikimr_log', 'kernel_log'):
            command_html = description_info.pop(key)
            command = command_html.removeprefix('<details><code>').removesuffix('</code></details>')
            with allure.step(f'{_pretty_str(key)}: {command}'):
                pass
    info_list = '<ul>' + ''.join(
        f'<li><strong>{escape(_pretty_str(k))}:</strong> {v}</li>'
        for k, v in description_info.items()
    ) + '</ul>'
    description = info_list + html[description_body_start:]
    allure.dynamic.description_html(_mark_cell_colors(description))
    allure.attach(html, "description.html", allure.attachment_type.HTML)

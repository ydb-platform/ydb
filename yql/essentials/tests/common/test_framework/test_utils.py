import errno
import json
import os
import re
import yatest.common
import zlib

from yql_utils import get_gateway_cfg_patch, get_param as yql_get_param, merge_gateway_cfg_patch
from google.protobuf import text_format
import yql.essentials.providers.common.proto.gateways_config_pb2 as gateways_config_pb2

try:
    SQLRUN_PATH = yatest.common.binary_path('yql/essentials/tools/sql2yql/sql2yql')
except BaseException:
    SQLRUN_PATH = None

try:
    YQLRUN_PATH = yatest.common.binary_path('yql/tools/yqlrun/yqlrun')
except BaseException:
    YQLRUN_PATH = None


def _make_hash(x):
    return zlib.crc32(repr(x).encode("utf-8")) & 0xffffffff


def get_sql2yql_gateway_args(config, suite, data_path, out_dir):
    # Let sql2yql parse extended translation flags with their arguments.
    path = yatest.common.source_path('yql/essentials/cfg/tests/gateways.conf')
    patch = get_gateway_cfg_patch(config)
    if patch:
        gateways = gateways_config_pb2.TGatewaysConfig()
        with open(path) as f:
            text_format.Merge(f.read(), gateways)
        merge_gateway_cfg_patch(os.path.join(data_path, suite, patch), gateways)
        path = os.path.join(out_dir, 'gateways.conf')
        with open(path, 'w') as f:
            f.write(text_format.MessageToString(gateways))

    args = ['--gateways-cfg=' + path]
    flags = yql_get_param('SQL_FLAGS')
    if flags:
        args.append('--flags=' + flags)
    return args


def recursive_glob(root, begin_template=None, end_template=None):
    for parent, dirs, files in os.walk(root):
        for filename in files:
            if begin_template is not None and not filename.startswith(begin_template):
                continue
            if end_template is not None and not filename.endswith(end_template):
                continue
            path = os.path.join(parent, filename)
            yield os.path.relpath(path, root)


def collect_argvalues_by_template(template, data_path):
    assert data_path is not None

    argvalues = []

    suites = [name for name in os.listdir(data_path) if os.path.isdir(os.path.join(data_path, name))]
    for suite in suites:
        for case in sorted([sql_query_path[:-len(template)]
                            for sql_query_path in recursive_glob(os.path.join(data_path, suite), end_template=template)]):
            argvalues.append((suite, case))

    return argvalues


def pytest_generate_tests_by_template(template, metafunc, data_path):
    if isinstance(template, str):
        template = [template]

    argvalues = []
    for t in template:
        argvalues += collect_argvalues_by_template(t, data_path)

    metafunc.parametrize(['suite', 'case'], argvalues)


def pytest_generate_sql_tests(metafunc, data_path, template=['.sql', '.yql']):
    pytest_generate_tests_by_template(template, metafunc, data_path)


def collect_argvalues_for_run(template, suites, currentPart, partsCount, data_path, mode_expander):
    assert data_path is not None
    argvalues = []

    if not suites:
        suites = sorted([name for name in os.listdir(data_path) if os.path.isdir(os.path.join(data_path, name))])

    for suite in suites:
        suite_dir = os.path.join(data_path, suite)
        # .sql's
        for case in sorted([sql_query_path[:-len(template)]
                            for sql_query_path in recursive_glob(suite_dir, end_template=template)]):
            case_program = case + template
            with open(os.path.join(suite_dir, case_program)) as f:
                if 'do not execute' in f.read():
                    continue

            # .cfg's
            configs = [
                cfg_file.replace(case + '-', '').replace('.cfg', '')
                for cfg_file in recursive_glob(suite_dir, begin_template=case + '-', end_template='.cfg')
            ]
            if os.path.exists(suite_dir + '/' + case + '.cfg'):
                configs.append('')
            to_append = []
            for cfg in sorted(configs):
                if _make_hash((suite, case, cfg)) % partsCount == currentPart:
                    to_append.append((suite, case, cfg))
            if not configs and _make_hash((suite, case, 'default.txt')) % partsCount == currentPart:
                to_append.append((suite, case, 'default.txt'))
            if mode_expander is None:
                argvalues += to_append
            else:
                argvalues += mode_expander(to_append)

    return argvalues


def pytest_generate_tests_for_run(metafunc, template=['.sql', '.yql'], suites=None, currentPart=0, partsCount=1, data_path=None, mode_expander=None):
    if isinstance(template, str):
        template = [template]

    argvalues = []
    for t in template:
        argvalues += collect_argvalues_for_run(t, suites, currentPart, partsCount, data_path, mode_expander)

    metafunc.parametrize(
        ['suite', 'case', 'cfg'] + (['what'] if mode_expander is not None else []),
        argvalues,
    )


def pytest_generate_tests_for_part(metafunc, currentPart, partsCount, data_path=None, template=['.sql', '.yql'], mode_expander=None):
    return pytest_generate_tests_for_run(metafunc, currentPart=currentPart, partsCount=partsCount,
                                         data_path=data_path, template=template, mode_expander=mode_expander)


def get_cfg_file(cfg, case):
    if cfg:
        return (case + '-' + cfg + '.cfg') if cfg != 'default.txt' else 'default.cfg'
    else:
        return case + '.cfg'


def validate_cfg(result):
    for r in result:
        assert r[0] in (
            "in",
            "in2",
            "out",
            "udf",
            "providers",
            "res",
            "mount",
            "canonize_peephole",
            "canonize_lineage",
            "peephole_use_blocks",
            "xsqlfail",
            "xfail",
            "pragma",
            "canonize_yt",
            "file",
            "http_file",
            "yt_file",
            "os",
            "param",
            "langver",
            "yql_select_test_mode",
            "gateway_cfg_patch",
            "yt_out_table_attr",
            ), "Unknown command in .cfg: %s" % (r[0])
        if r[0] == "yql_select_test_mode":
            assert len(r) == 2 and r[1] in ("default", "reverse", "skip_comparison"), \
                "Invalid yql_select_test_mode setting: %s" % " ".join(r)


def get_config(suite, case, cfg, data_path):
    assert data_path is not None

    def read_config(name):
        with open(os.path.join(data_path, suite, get_cfg_file(name, case))) as stream:
            config = [line.split() for line in stream if line.strip()]
        validate_cfg(config)
        return config

    config = read_config(cfg)
    if cfg == 'default.txt':
        return config

    try:
        defaults = read_config('default.txt')
    except IOError as error:
        if error.errno != errno.ENOENT:
            raise
        return config

    inherit = {'canonize_peephole', 'canonize_lineage', 'peephole_use_blocks', 'langver', 'yql_select_test_mode'}
    inherit.difference_update(entry[0] for entry in config)
    return config + [entry for entry in defaults if entry[0] in inherit]


def load_json_file_strip_comments(path):
    with open(path) as file:
        return '\n'.join([line for line in file.readlines() if not line.startswith('#')])


def get_parameters_files(suite, config, data_path):
    assert data_path is not None

    result = []
    for line in config:
        if len(line) != 3 or not line[0] == "param":
            continue

        result.append((line[1], os.path.join(data_path, suite, line[2])))

    return result


def get_parameters_json(suite, config, data_path):
    assert data_path is not None
    parameters_files = get_parameters_files(suite, config, data_path)
    data = {}
    for p in parameters_files:
        value_json = json.loads(load_json_file_strip_comments(p[1]))
        data[p[0]] = {'Data': value_json}

    return data


def output_dir(name):
    output_dir = yatest.common.output_path(name)
    if not os.path.isdir(output_dir):
        os.mkdir(output_dir)
    return output_dir


def run_sql_on_mr(name, query, kikimr):
    out_dir = output_dir(name)
    opt_file = os.path.join(out_dir, 'opt.yql')
    results_file = os.path.join(out_dir, 'results.yson')

    try:
        kikimr(
            'yql-exec -d 1 -P %s --sql --run --optimize -i /dev/stdin --oexpr %s --oresults %s' % (
                kikimr.yql_pool_id,
                opt_file,
                results_file
            ),
            stdin=query
        )
    except yatest.common.ExecutionError as e:
        runyqljob_result = e.execution_result
        assert 0, 'yql-exec finished with error: \n\n%s \n\non program: \n\n%s' % (
            runyqljob_result.std_err,
            query
        )
    return opt_file, results_file


def normalize_table(csv, fields_order=None):
    '''
    :param csv: table content
    :param fields_order: normal order of fields (default: 'key', 'subkey', 'value')
    :return: normalized table content
    '''
    if not csv.strip():
        return ''

    headers = csv.splitlines()[0].strip().split(';')

    if fields_order is None:
        if len(set(headers)) < len(headers):
            # we have duplicates in case of joining tables, let's just cut headers and return as is
            return '\n'.join(csv.splitlines()[1:])

        fields_order = headers

    normalized = ''

    if any(field not in headers for field in fields_order):
        fields_order = sorted(headers)

    translator = {
        field: headers.index(field) for field in fields_order
    }

    def normalize_cell(s):
        if s == 't':
            return 'true'
        if s == 'f':
            return 'false'

        if '.' in s:
            try:
                f = float(s)
                return str(str(int(f)) if f.is_integer() else f)
            except ValueError:
                return s
        else:
            return s

    for line in csv.splitlines()[1:]:
        line = line.strip().split(';')
        normalized_cells = [normalize_cell(line[translator[field]]) for field in fields_order]
        normalized += '\n' + ';'.join(normalized_cells)

    return normalized.strip()


def replace_vars(sql_query, var_tag):
    """
    Sql can contain comment like /* yt_local_var: VAR_NAME=VAR_VALUE */
    it will replace VAR_NAME with VAR_VALUE within sql query
    """
    vars = re.findall(r"\/\* {}: (.*)=(.*) \*\/".format(var_tag), sql_query)
    for var_name, var_value in vars:
        sql_query = re.sub(re.escape(var_name.strip()), var_value.strip(), sql_query)
    return sql_query


def get_case_file(data, suite, case, exts=['.sql', '.yql']):
    if isinstance(exts, str):
        exts = [exts]

    files = [os.path.join(data, suite, '%s%s' % (case, ext)) for ext in exts]
    files = [file for file in files if os.path.exists(file)]
    assert len(files) != 0, 'No file for %s/%s found' % (suite, case)
    assert len(files) == 1, 'Ambiguous files for %s/%s: %s' % (suite, case, exts)
    return files[0]

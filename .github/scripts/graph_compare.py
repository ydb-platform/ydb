#! /usr/bin/python3 -u

# Compares build graphs for two given refs in the current directory git repo
# Saves a fresh execution graph for affected YDB suites and existing build targets
# Parameters: base_commit_sha head_commit_sha

import os
import tempfile
import argparse
import json
import shlex
import shutil
import subprocess


def exec(command: str):
    print(f'++ {command}')
    rc = os.system(command)
    if rc != 0:
        print(f'failed, return code {rc}')
        exit(1)


def log(msg: str):
    print(msg)


def prepare_execution_graph(ya_make_command, selected_graph, selected_context, graph_path, context_path, workdir):
    whitelist_path = os.path.join(workdir, 'execution_tests.json')
    with open(os.path.join(workdir, 'uids.json')) as stream:
        has_results = bool(json.load(stream))
    if not has_results:
        shutil.copyfile(selected_graph, graph_path)
        shutil.copyfile(selected_context, context_path)
        return
    ya = ya_make_command.split(' ')[0]
    ya_bin = subprocess.check_output(f'{ya} --print-path', shell=True, text=True).strip()
    helper = os.path.join(workdir, 'graph_compare_execution.py')
    env = dict(os.environ, Y_PYTHON_ENTRY_POINT=':main')
    subprocess.run([ya_bin, helper, 'export', selected_context, whitelist_path], env=env, check=True)
    with open(whitelist_path) as stream:
        has_tests = bool(json.load(stream))
    if not has_tests:
        shutil.copyfile(selected_graph, graph_path)
        shutil.copyfile(selected_context, context_path)
        return
    # Compare stable identities, then generate ordinary uncached test commands for execution.
    # Retain the original root so build-only results are not lost by suite selection.
    fresh_graph = os.path.join(workdir, 'graph_execution_full.json')
    arguments = ['ydb',
        '--retest', '--test-whitelist-path', whitelist_path,
        '--save-graph-to', fresh_graph, '--save-context-to', context_path,
    ]
    log('Generate fresh execution graph...')
    exec(ya_make_command + ' ' + shlex.join(arguments))
    subprocess.run([ya_bin, helper, 'cut', selected_graph, selected_context,
                    fresh_graph, context_path, graph_path], env=env, check=True)


def main(ya_make_command: str, graph_path: str, context_path: str, base_commit: str, head_commit: str) -> None:
    ya = ya_make_command.split(' ')[0]

    workdir = os.getenv('workdir')
    if not workdir:
        # Prefer job TMP_DIR (cleaned after build_and_test_ya) over system /tmp.
        parent = os.getenv('TMP_DIR')
        if parent:
            workdir = tempfile.mkdtemp(prefix='graph_compare_', dir=parent)
        else:
            workdir = tempfile.mkdtemp()

    log(f'Workdir: {workdir}')
    # Checkout can remove the helper when the compared commits predate this script.
    helper = os.path.join(os.path.dirname(os.path.realpath(__file__)), 'graph_compare_execution.py')
    pinned_helper = os.path.join(workdir, 'graph_compare_execution.py')
    if os.path.realpath(helper) != os.path.realpath(pinned_helper):
        shutil.copyfile(helper, pinned_helper)
    log('Checkout base commit...')
    exec(f'git checkout {base_commit}')
    log('Build graph for base commit...')
    exec(f'{ya_make_command} ydb --cache-tests --save-graph-to {workdir}/graph_base.json --save-context-to {workdir}/context_base.json')

    log('Checkout head commit...')
    exec(f'git checkout {head_commit}')
    log('Build graph for head commit...')
    exec(f'{ya_make_command} ydb --cache-tests --save-graph-to {workdir}/graph_head.json --save-context-to {workdir}/context_head.json')

    log('Generate diff graph...')
    selected_graph = f'{workdir}/graph_selected.json'
    selected_context = f'{workdir}/context_selected.json'
    exec(f'{ya} tool ygdiff --old {workdir}/graph_base.json --new {workdir}/graph_head.json --cut {selected_graph} --dump-uids {workdir}/uids.json')

    log('Generate diff context...')
    exec(f'{ya} tool contexts_difference {workdir}/context_base.json {workdir}/context_head.json {selected_context} {workdir}/uids.json')
    prepare_execution_graph(ya_make_command, selected_graph, selected_context, graph_path, context_path, workdir)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument(
        '--result-graph-path', '-g', type=str, dest='result_graph_path', required=True,
        help='Path to result graph'
    )
    parser.add_argument(
        '--result-context-path', '-c', type=str, dest='result_context_path', required=True,
        help='Path to result context'
    )
    parser.add_argument(
        '--ya-make-command', '-y', type=str, dest='ya_make_command', required=True,
        help='Ya make command'
    )
    parser.add_argument(dest='base_commit', help='Base commit')
    parser.add_argument(dest='head_commit', help='Head commit')
    opts = parser.parse_args()
    main(
        ya_make_command=opts.ya_make_command,
        graph_path=opts.result_graph_path,
        context_path=opts.result_context_path,
        base_commit=opts.base_commit,
        head_commit=opts.head_commit
    )

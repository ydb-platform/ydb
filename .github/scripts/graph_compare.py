#! /usr/bin/python3 -u

# Compares build graphs for two given refs in the current directory git repo
# Select affected targets and run tests with directory outputs.
# Parameters: base_commit_sha head_commit_sha

import argparse
import json
import os
import tempfile


def exec(command: str):
    print(f'++ {command}')
    rc = os.system(command)
    if rc != 0:
        print(f'failed, return code {rc}')
        exit(1)


def log(msg: str):
    print(msg)


def skips_chunk_outputs(node):
    # With --dont-merge-split-tests the accumulator forwards the original
    # directories and skips both representations when merging reports.
    cmds = node.get('cmds', [])
    if len(cmds) != 1:
        return False
    args = cmds[0]['cmd_args']
    if args[1:2] != ['results_accumulator'] or '--keep-paths' not in args:
        return False
    options = set(zip(args, args[1:]))
    return (('--skip-file', 'testing_out_stuff.tar.zstd') in options
            and ('--skip-dir', 'testing_out_stuff') in options)


def disable_cache(node):
    # Preserve UIDs referenced by the original context, but never cache
    # directory-only results under an archive-producing UID.
    node['cache'] = False
    node.pop('self_uid', None)


def use_directory_outputs(graph):
    tests = {
        node['uid']: node
        for node in graph['graph']
        if node.get('node-type') == 'test'
    }
    consumers = {uid: [] for uid in tests}
    for node in graph['graph']:
        for dep in node.get('deps', []):
            if dep in consumers:
                consumers[dep].append(node)

    accumulators = {
        uid for uid, node in tests.items()
        if not consumers[uid] and skips_chunk_outputs(node)
    }
    changed = 0
    for uid, node in tests.items():
        if not node.get('stable_dir_outputs'):
            continue
        parents = consumers[uid]
        accumulator = None
        if parents:
            # A downstream merger or any additional consumer may need the tar.
            if len(parents) != 1 or parents[0]['uid'] not in accumulators:
                continue
            accumulator = parents[0]
        for cmd in node['cmds']:
            args = cmd['cmd_args']
            if args[1:2] != ['run_test'] or '--dir-outputs' not in args or '--should-tar-dir-outputs' not in args:
                continue
            i = args.index('--should-tar-dir-outputs')
            if args[i + 1:i + 2] != ['--tar'] or i + 2 >= len(args):
                continue
            archive = args[i + 2]
            if archive not in node['outputs'] or not archive.endswith('/testing_out_stuff.tar.zstd'):
                continue
            directory = os.path.join(os.path.dirname(archive), 'testing_out_stuff')
            if directory not in node.get('dir_outputs', []):
                continue

            if accumulator is not None:
                if directory not in accumulator.get('dir_outputs', []) or archive not in accumulator.get('outputs', []):
                    continue
                if archive in accumulator.get('tared_outputs', []):
                    continue
                accumulator['outputs'].remove(archive)
                if archive in accumulator.get('inputs', []):
                    accumulator['inputs'].remove(archive)
                disable_cache(accumulator)

            del args[i:i + 3]
            node['outputs'].remove(archive)
            node['stable_dir_outputs'] = False
            disable_cache(node)
            changed += 1
            break
    return changed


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
    log('Checkout base commit...')
    exec(f'git checkout {base_commit}')
    log('Build graph for base commit...')
    exec(f'{ya_make_command} ydb --cache-tests --save-graph-to {workdir}/graph_base.json --save-context-to {workdir}/context_base.json')

    log('Checkout head commit...')
    exec(f'git checkout {head_commit}')
    log('Build graph for head commit...')
    exec(f'{ya_make_command} ydb --cache-tests --save-graph-to {workdir}/graph_head.json --save-context-to {workdir}/context_head.json')

    log('Generate diff graph...')
    selected_graph = os.path.join(workdir, 'graph_selected.json')
    exec(f'{ya} tool ygdiff --old {workdir}/graph_base.json --new {workdir}/graph_head.json --cut {selected_graph} --dump-uids {workdir}/uids.json')

    with open(selected_graph) as stream:
        graph = json.load(stream)
    log(f'Using directory outputs for {use_directory_outputs(graph)} test nodes')
    for node in graph['graph']:
        if node.get('node-type') != 'test':
            continue
        args = node['cmds'][0]['cmd_args']
        archives = {key: [path for path in node.get(key, []) if path.endswith('testing_out_stuff.tar.zstd')]
                    for key in ('inputs', 'outputs', 'tared_outputs')}
        log(f"Chunk verification: {args[1]} dirs={node.get('dir_outputs')} archives={archives} cache={node.get('cache')}")
        if args[1] == 'results_accumulator':
            log(f"Accumulator options: {[arg for arg in args if arg.startswith('--skip') or arg == '--keep-paths']}")
    with open(graph_path, 'w') as stream:
        json.dump(graph, stream, separators=(',', ':'))
    del graph

    log('Generate diff context...')
    exec(f'{ya} tool contexts_difference {workdir}/context_base.json {workdir}/context_head.json {context_path} {workdir}/uids.json')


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

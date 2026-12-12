"""Export execution selectors from graph/context files produced by this Ya invocation."""

import json
import pickle
import sys


def load_suites(context_path):
    with open(context_path) as stream:
        context = json.load(stream)
    # Contexts are trusted local outputs of the preceding graph generation.
    return [pickle.loads(value.encode('latin-1'), encoding='utf-8') for value in context['tests'].values()]


def suite_key(suite):
    return suite.project_path, suite.get_type()


def export(context_path, whitelist_path):
    suites = load_suites(context_path)
    selectors = sorted({(*suite_key(suite), tuple(suite.get_additional_filters())) for suite in suites})
    with open(whitelist_path, 'w') as stream:
        # Explicit inclusion keeps legacy pytest aliases from widening the type selector.
        json.dump([
            {'path': path, 'suite_type': '+' + kind, 'test_filter': list(filters)}
            for path, kind, filters in selectors
        ], stream)

    print(json.dumps({'suites': len(suites), 'selectors': len(selectors)}))


def cut(selected_graph_path, selected_context_path, fresh_graph_path, fresh_context_path, result_path):
    from devtools.ya.build.graph import strip_graph
    from devtools.ya.yalibrary import sjson

    # Only the old result roots are needed; do not materialize its commands again.
    with open(selected_graph_path, 'rb') as stream:
        selected = sjson.load(stream, root_key_white_list=('result',))
    selected_roots = set(selected['result'])
    del selected
    build_results = selected_roots.copy()
    selected_suites = set()
    for suite in load_suites(selected_context_path):
        outputs = suite.output_uids
        if not selected_roots.isdisjoint(outputs):
            selected_suites.add(suite_key(suite))
        build_results.difference_update(outputs)

    with open(fresh_graph_path, 'rb') as stream:
        fresh = sjson.load(stream, intern_keys=True, intern_vals=True)
    if any(node.get('node-type') == 'test' and node['uid'] in build_results for node in fresh['graph']):
        raise ValueError('A selected test result is missing from the suite context')

    # Ya can combine multiple filter rows for one suite and expand patterns into test names.
    fresh_roots = set(fresh['result'])
    test_results = set()
    represented_suites = set()
    for suite in load_suites(fresh_context_path):
        outputs = fresh_roots.intersection(suite.output_uids)
        if outputs:
            test_results.update(outputs)
            represented_suites.add(suite_key(suite))
    missing_suites = selected_suites - represented_suites
    if missing_suites:
        raise ValueError('Selected suites are missing execution roots: {}'.format(sorted(missing_suites)))
    unexpected_suites = represented_suites - selected_suites
    if unexpected_suites:
        raise ValueError('Unselected suites have execution roots: {}'.format(sorted(unexpected_suites)))

    roots = build_results | test_results
    missing = roots - {node['uid'] for node in fresh['graph']}
    if missing or not roots:
        raise ValueError('Invalid execution roots: missing={}, count={}'.format(sorted(missing), len(roots)))
    fresh.update(strip_graph(fresh, result=sorted(roots)))
    with open(result_path, 'wb') as stream:
        sjson.dump(fresh, stream)


if __name__ == '__main__':
    {'export': export, 'cut': cut}[sys.argv[1]](*sys.argv[2:])

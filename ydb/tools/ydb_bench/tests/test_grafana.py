import json
import re
import shutil
import subprocess
import unittest
from unittest import mock

from ydb.tools.ydb_bench.lib import grafana, monitoring_settings_ui, web
from ydb.tools.ydb_bench.lib.common import BenchmarkError


class GrafanaTest(unittest.TestCase):
    def setUp(self):
        self.settings = mock.Mock()
        self.settings.snapshot.return_value = dict(
            owner_id='a',
            revision=1,
            settings=dict(
                grafana_url='http://browser/grafana',
                grafana_api_url='http://internal',
                grafana_token='secret',
                grafana_datasource_uid='prometheus',
            ),
        )
        self.hosts = mock.Mock(id='a')
        self.client = grafana.Grafana(self.settings, self.hosts)

    def test_bundle_scopes_all_queries_and_retains_unique_uids(self):
        for name in grafana.BUNDLES:
            result = grafana.dashboard(name, 'prometheus')
            self.assertEqual(grafana.bundle_uid(name), result['uid'])
            self.assertLessEqual(len(result['uid']), 40)
            self.assertIsNone(result['id'])
            self.assertEqual('', result['refresh'])
            expressions = []

            def visit(item):
                if isinstance(item, dict):
                    if 'expr' in item:
                        expressions.append(item['expr'])
                    for child in item.values():
                        visit(child)
                elif isinstance(item, list):
                    for child in item:
                        visit(child)

            visit(result['panels'])
            self.assertTrue(expressions)
            for expression in expressions:
                if expression in ('', 'vector(1)'):
                    continue
                self.assertIn('bench_attempt=~"$bench_attempt"', expression)
                self.assertIn('bench_run=${bench_run:doublequote}', expression)
                self.assertIn('bench_profile=~"$bench_profile"', expression)
                self.assertNotIn('database="$database"', expression)
            variables = {v['name']: v for v in result['templating']['list']}
            self.assertEqual('prometheus', variables['ds']['current']['value'])
            for key in grafana.SCOPE:
                # The URL values All and $__all must stay distinct in Grafana 12.
                self.assertFalse(variables[key]['includeAll'])
                self.assertEqual(key != 'bench_run', variables[key]['multi'])
                # Grafana 9 treats a run ID equal to allValue as the wildcard.
                expected = {'bench_run': None, 'bench_profile': '.+'}.get(key, '.*')
                self.assertEqual(expected, variables[key]['allValue'])
            for variable in variables.values():
                if variable['type'] == 'query':
                    query = variable['definition']
                    self.assertIn('bench_run=${bench_run:doublequote}', query)
                    self.assertEqual(1, query.count('bench_run='), query)
                    self.assertNotIn('bench_run!=', query)
                    self.assertNotIn('bench_profile!=', query)
                    self.assertIn('bench_profile=~"$bench_profile|.",bench_profile=~"$bench_profile|"', query)
            if 'database' in variables:
                self.assertTrue(variables['database']['includeAll'])
                if 'dsProxyPool' not in variables:
                    self.assertEqual('.*', variables['database']['allValue'])

    def test_profile_lookup_selects_only_the_requested_profile(self):
        dashboard = grafana.dashboard('distributed-storage-latencies-leveled', 'prometheus')
        variables = {v['name']: v for v in dashboard['templating']['list']}
        query = variables['vdiskJob']['definition']
        patterns = re.findall(r'bench_profile=~"([^"]*)"', query)
        self.assertEqual(2, len(patterns))
        profiles = ['read.v2', 'readXv2', 'x', '.', 'All', '']
        for value, expected in [
            (r'read\.v2', ['read.v2']),
            ('x', ['x']),
            ('All', ['All']),
            (variables['bench_profile']['allValue'], profiles[:-1]),
        ]:
            filters = [pattern.replace('$bench_profile', value) for pattern in patterns]
            self.assertEqual(expected, [p for p in profiles if all(re.fullmatch(f, p) for f in filters)])
            # Grafana rechecks Prometheus results without anchoring or unescaping the patterns.
            for profile in expected:
                for pattern in filters:
                    self.assertRegex(profile, pattern.replace('\\', '\\\\'))

    def test_latency_dropdowns_follow_benchmark_scope(self):
        dashboard = grafana.dashboard('distributed-storage-latencies-leveled', 'prometheus')
        variables = {v['name']: v for v in dashboard['templating']['list']}
        for name, label in [('vdiskJob', 'job'), ('storagePool', 'storagePool'), ('dsProxyPool', 'storagePool')]:
            variable = variables[name]
            query = variable['query']['query']
            self.assertEqual(variable['definition'], query)
            self.assertEqual(2, variable['refresh'])
            self.assertTrue(query.endswith(f', {label})'), query)
            self.assertFalse(variable['regex'])
            for key in ('bench_host', 'bench_benchmark', 'bench_attempt'):
                self.assertIn(f'{key}=~"${key}"', query)
        for name in ('vdiskJob', 'storagePool'):
            self.assertTrue(variables[name]['definition'].startswith('label_values(vdisks_VDiskCount{'))
            self.assertNotIn('LatencyMs_bucket', variables[name]['definition'])
        self.assertIn('job="$vdiskJob"', variables['storagePool']['definition'])
        proxy = variables['dsProxyPool']['definition']
        self.assertIn('__name__="dsproxynode_responseTimeMs_bucket"', proxy)
        self.assertIn('database=~"$database|.",database=~"$database|"', proxy)
        self.assertIn('le="+Inf"', proxy)
        self.assertNotIn('$vdiskJob', proxy)
        self.assertTrue(variables['database']['includeAll'])
        # A pool can contain both named and unlabeled samples. All must match
        # only named databases, as the DSProxy pool selector does.
        self.assertEqual('.+', variables['database']['allValue'])

        headings = [panel['options']['content'] for panel in dashboard['panels'] if panel['type'] == 'text']
        self.assertIn('<h1>DSProxy · ${dsProxyPool:html}</h1>', headings)
        self.assertIn('<h1>VDisks · ${storagePool:html}</h1>', headings)

        for panel in dashboard['panels']:
            for target in panel.get('targets', []):
                # Grafana 12 expands pool-$vdiskJob a second time on unscoped queries.
                self.assertEqual([{'name': 'ydb-storage', 'title': 'YDB storage'}], target.get('scopes'))
                if 'dsproxynode_responseTimeMs_bucket' in target['expr']:
                    self.assertIn('database=~"$database"', target['expr'])
                    self.assertIn('storagePool=`${dsProxyPool:raw}`', target['expr'])
                if 'vdisks_' in target['expr']:
                    self.assertIn('storagePool=`${storagePool:raw}`', target['expr'])
                if 'vdisks_(async|extended)_LatencyMs_bucket' in target['expr']:
                    self.assertIn('job="$vdiskJob"', target['expr'])
                    self.assertEqual(1, target['expr'].count('bench_host='))

    def test_quoted_braces_are_not_selectors(self):
        value = grafana.scoped_expression('sum(x{label=~"x{1,2}"})')
        self.assertIn('label=~"x{1,2}"', value)
        self.assertEqual(1, value.count('bench_host='))

    def test_bare_metrics_and_grouping(self):
        value = grafana.scoped_expression('sum by(le) (rate(tablets_total[$__rate_interval])) / scalar(count(x{}))')
        self.assertEqual(2, value.count('bench_host='))
        self.assertIn('sum by(le) (rate(tablets_total{', value)
        self.assertIn('[$__rate_interval]', value)
        self.assertEqual('vector(1)', grafana.scoped_expression('vector(1)'))

    def test_catalog_contains_more_than_original_two(self):
        self.assertIn('distributed-storage-self-heal', grafana.BUNDLES)
        self.assertIn('topic-consumer', grafana.BUNDLES)

    def test_catalog_merges_bundles_and_redacts_datasource_details(self):
        with mock.patch.object(
            self.client,
            '_request',
            side_effect=[
                [
                    dict(uid='external', title='<Dashboard>'),
                    dict(uid='ydb-bench-actors-v1', title='YDB benchmark · Actors'),
                    dict(uid=grafana.bundle_uid('cpu'), title='YDB benchmark · CPU (v2)'),
                ],
                [
                    dict(uid='p', name='Prometheus', type='prometheus', password='secret'),
                    dict(uid='l', name='Loki', type='loki'),
                ],
            ],
        ):
            result = self.client.execute('catalog')
        dashboards = {item['uid']: item for item in result['dashboards']}
        self.assertEqual(len(grafana.BUNDLES) + 2, len(dashboards))
        self.assertTrue(dashboards['ydb-bench-actors-v1']['installed'])
        self.assertEqual('actors', dashboards['ydb-bench-actors-v1']['bundle'])
        self.assertTrue(dashboards[grafana.bundle_uid('cpu')]['installed'])
        actors = grafana.dashboard('actors', 'p')
        self.assertNotEqual(dashboards['ydb-bench-actors-v1']['title'], actors['title'])
        self.assertEqual(actors['title'], dashboards[actors['uid']]['title'])
        self.assertFalse(dashboards[actors['uid']]['installed'])
        self.assertEqual([dict(uid='p', name='Prometheus')], result['datasources'])
        self.assertNotIn('secret', json.dumps(result))

    def test_install_does_not_overwrite(self):
        options = dict(bundle='actors', datasource_uid='p', revision=1)
        with mock.patch.object(self.client, '_request', return_value={'dashboard': {}}) as request:
            with self.assertRaisesRegex(BenchmarkError, 'already exists'):
                self.client.execute('install', options)
            self.assertEqual(1, request.call_count)
        with mock.patch.object(self.client, '_request', side_effect=[None, dict(type='prometheus'), {}]) as request:
            self.client.execute('install', options)
            self.assertFalse(request.call_args.args[2]['overwrite'])
        with self.assertRaisesRegex(BenchmarkError, 'changed'):
            self.client.execute('install', dict(options, revision=0))

    def test_owner_forwarding_and_loop_guard(self):
        self.settings.snapshot.return_value['owner_id'] = 'b'
        with mock.patch.object(grafana, 'exchange', return_value={}) as exchange:
            self.client.execute('catalog')
            self.assertEqual('grafana', exchange.call_args.args[1])
            with self.assertRaises(BenchmarkError):
                self.client.execute('catalog', forwarded=True)

    def test_http_errors_do_not_leak_response_or_token(self):
        with mock.patch.object(grafana, 'build_opener') as opener:
            opener.return_value.open.side_effect = grafana.HTTPError('http://internal', 403, 'secret', {}, None)
            with self.assertRaises(BenchmarkError) as error:
                self.client.execute('catalog')
            self.assertNotIn('secret', str(error.exception))
            self.assertIn('403', str(error.exception))

    @unittest.skipUnless(shutil.which('node'), 'node is required for dashboard link checks')
    def test_config_cache_and_stable_reservation_button(self):
        script = monitoring_settings_ui.JS
        script += web._JS[
            web._JS.index('function renderLocalYdbProfile(') : web._JS.index('async function mountLocalYdbProfile(')
        ]
        script += r'''
const assert=require('assert');
let now=1000,requests=[],opened;
Date.now=()=>now;
api=path=>{assert.equal(path,'/api/grafana/config');return new Promise((resolve,reject)=>requests.push({resolve,reject}))};
class Element{
  constructor(){this.isConnected=true;this.children=[];this.dataset={}}
  querySelector(){return this.children[0]||null}
  replaceChildren(){this.children=[]}
  append(value){this.children.push(value)}
}
document={createElement:()=>new Element(),querySelector:()=>({remove(){}})};
showGrafanaChooser=(...args)=>opened=args;
esc=String;displayError=String;savedYdbConfigurationHtml=()=>'';
const tick=()=>new Promise(resolve=>setImmediate(resolve));
(async()=>{
  const first=new Element(),second=new Element();
  let a=mountGrafana(first,'run',{profile:'a'},1,2),b=mountGrafana(second,'run',{profile:'b'},1,2);
  assert.equal(requests.length,1);
  requests[0].resolve({configured:true,local_id:'host'});await Promise.all([a,b]);
  const button=first.children[0];
  for(let i=0;i<5;i++)await mountGrafana(first,'run',{profile:'a'},1,10+i);
  assert.equal(first.children[0],button);assert.equal(requests.length,1);
  button.onclick();assert.equal(opened[4],14);
  now+=30001;a=mountGrafana(first,'run',{profile:'a'},1,20);
  assert.equal(first.children[0],button);assert.equal(requests.length,2);
  requests[1].reject(Error('temporary'));await a;
  assert.equal(first.children[0],button);
  await mountGrafana(first,'run',{},1,21);assert.equal(requests.length,2);
  invalidateGrafanaConfig();a=mountGrafana(first,'run',{},1,22);
  requests[2].resolve({configured:false});await a;
  assert.equal(first.children.length,0);
  await mountGrafana(first,'run',{},1,23);assert.equal(requests.length,3);
  invalidateGrafanaConfig();a=mountGrafana(first,'run',{},1,24);
  invalidateGrafanaConfig();b=mountGrafana(first,'run',{},1,25);
  requests[4].resolve({configured:false});await b;
  requests[3].resolve({configured:true});await a;
  assert.equal(first.children.length,0);
  invalidateGrafanaConfig();a=mountGrafana(first,'run',{},1,26);
  requests[5].reject(Error('offline'));await a;
  await mountGrafana(first,'run',{},1,27);assert.equal(requests.length,6);
  now+=10001;a=mountGrafana(first,'run',{},1,28);
  requests[6].resolve({configured:true,local_id:'host'});await a;
  assert.equal(first.children.length,1);
  const detached=new Element();detached.isConnected=false;
  await mountGrafana(detached,'run',{},1,2);assert.equal(detached.children.length,0);
  await mountGrafana(first,'run',{},NaN,2);assert.equal(first.children.length,0);
  const container={dataset:{localYdbRunId:'run'},parts:{},rebuilds:0,
    querySelector(key){return this.parts[key]||null},
    set innerHTML(value){this.rebuilds++;this.parts={
      '[data-reservation-body]':{},'[data-reservation-status]':{},'[data-reservation-grafana]':new Element()}}};
  const data={parameters:{mode:'deploy'},state:'running',progress:{phase:'cluster-ready'},
    benchmark:'dedicated-ydb',profile:'test',started_at:'2026-09-28T00:00:00Z'};
  renderLocalYdbProfile(container,data);await tick();
  const control=container.parts['[data-reservation-grafana]'].children[0];assert(control);
  for(let i=0;i<5;i++){renderLocalYdbProfile(container,data);await tick()}
  assert.equal(container.rebuilds,1);
  assert.equal(container.parts['[data-reservation-grafana]'].children[0],control);
  assert.equal(requests.length,7);
})().catch(error=>{console.error(error);process.exitCode=1});
'''
        subprocess.run([shutil.which('node'), '-e', script], check=True, capture_output=True, timeout=10)

    @unittest.skipUnless(shutil.which('node'), 'node is required for dashboard link checks')
    def test_link_context_and_no_sample_count(self):
        script = monitoring_settings_ui.JS
        entries = [
            dict(uid='ydb-bench-cpu-v1', title='Old CPU'),
            dict(uid='ydb-bench-distributed-storag-3b2fa5cd-v1', title='Old storage'),
            dict(uid=grafana.bundle_uid('cpu'), title='CPU'),
            dict(uid='external', title='External'),
        ]
        with mock.patch.object(self.client, '_request', side_effect=[entries, []]):
            installed = [item for item in self.client.execute('catalog')['dashboards'] if item['installed']]
        script += '\nconst installed = ' + json.dumps(installed) + ';\n'
        script += web._JS[web._JS.index('function splitRunRef(') : web._JS.index('function hostApiPath(')]
        script += r'''
const assert=require('assert');
const esc=String, jsonOptions=value=>value;
const hostId='60834016-4866-405f-bdbc-63271c093b06', runRef=hostId+":eve's:run.v1";
const window={addEventListener(){}}, links=[];
let install, opened;
class Element {
  constructor(){this.isConnected=true;this.options=['p'];this.value='p'}
  showModal(){} setAttribute(){} addEventListener(){} replaceWith(){}
  querySelector(){return new Element()}
  append(child){
    if(child.href)links.push(new URL(child.href));
    if(child.textContent==='Install and open')install=child;
  }
  click(){opened=new URL(this.href)}
}
const document={body:new Element(),querySelector(){},createElement:()=>new Element()};
const api=async path=>path.endsWith('/catalog')?{
  url:'https://example',revision:1,datasources:[{uid:'p',name:'p'}],
  dashboards:[...installed,{uid:'ydb-bench-actors-v1',bundle:'actors',installed:false,title:'Actors'}]
}:{url:'https://example',uid:'ydb-bench-actors-v2'};
(async()=>{
  await showGrafanaChooser(new Element(),runRef,{},1000,2000,'local');
  assert.equal(links.length,installed.length);
  installed.forEach((item,i)=>{
    assert.equal(links[i].searchParams.get('var-database'),item.uid==='external'?null:'$__all',item.uid);
    assert.equal(links[i].searchParams.get('var-bench_host'),hostId);
    assert.equal(links[i].searchParams.get('var-bench_run'),"eve's:run.v1");
    assert.equal(grafanaDashboardHint(item).includes('v2'),item.uid.endsWith('-v1'),item.uid);
  });
  // The settings owner upgraded after returning the catalog.
  await install.onclick();
  assert.equal(opened.pathname,'/d/ydb-bench-actors-v2');
})().catch(error=>{console.error(error);process.exitCode=1});
const url=new URL(grafanaLink('https://example/grafana','uid',runRef,hostId,
  {benchmark:'distributed-ydb',profile:'a/b & c',attempt:'verification'},1000.2,2000.2,'p',true));
assert.equal(url.pathname,'/grafana/d/uid');
assert.equal(url.searchParams.get('var-bench_profile'),'a/b & c');
assert.equal(url.searchParams.get('var-bench_attempt'),'verification');
assert.equal(url.searchParams.get('from'),'1000');
assert.equal(url.searchParams.get('to'),'2001');
const deployment=new URL(grafanaLink('https://example/grafana','uid',runRef,hostId,
  {benchmark:'distributed-ydb',profile:'reservation',attempt:'deployment'},1000,61000,'p',true));
assert.equal(deployment.searchParams.get('var-bench_attempt'),'deployment');
assert.equal(deployment.searchParams.get('var-bench_profile'),'reservation');
assert.equal(deployment.searchParams.get('to'),'61000');
'''
        subprocess.run([shutil.which('node'), '-e', script], check=True, capture_output=True, timeout=10)
        self.assertNotIn("value.samples+' / '", monitoring_settings_ui.JS)

import {createAllocationBar} from '../metric-chart/allocation.js';
import {createMetricChart,createMetricChartCursorGroup} from '../metric-chart/chart.js';
import {createInMemoryMetricsClient,formatQuery} from '../metric-chart/client.js';

const $=id=>document.getElementById('imo-'+id);
const text=(tag,value)=>{const element=document.createElement(tag);element.textContent=value;return element;};
$('root').closest('.container')?.classList.add('imo-page');
const params=new URLSearchParams(location.search);
const poolPage=params.get('page')==='pool';
const poolName=params.get('pool')||'';
$('content').append($(poolPage?'pool-template':'overview-template').content.cloneNode(true));
$('back').hidden=!poolPage;
$('title').textContent=poolPage?'Pool · '+poolName:'Memory pools';
const overviewParams=new URLSearchParams({page:poolPage?'pool':'overview'});
if(poolPage)overviewParams.set('pool',poolName);
const client=createInMemoryMetricsClient({endpoint:'metrics?'+overviewParams});
const metricPrefix=poolPage?'inmemory_metrics.pool.':'inmemory_metrics.';
const filters=poolPage?[{label:'pool',op:'==',value:poolName}]:[];
const panels=[
    {title:'Memory',unit:'bytes',names:{memory_used_bytes:'Allocated chunk memory',committed_bytes:'Recorded bytes'},metrics:['memory_used_bytes','committed_bytes']},
    {title:'Metric lines',metrics:['lines','closed_lines']},
    {title:'Chunks',type:'area',names:{used_chunks:'Used',free_chunks:'Free'},metrics:['used_chunks','free_chunks']},
    {title:'Append failures',metrics:['append_failures_total']},
];
const queries=panels.flatMap(panel=>panel.metrics.map(metric=>({id:metric,metric:metricPrefix+metric,filters})));
let data=null,series=[],fixed=null,selectedLine=null,controller,timer,version=0;
const allocation=poolPage&&createAllocationBar($('allocation'),{legend:false,maxSegments:64,onPin:pause,onSelect:segment=>{selectedLine=segment.lineId;$('filter').value=segment.name;drawLines();}});
function pause(){clearTimeout(timer);$('live').checked=false;}
const cursorGroup=createMetricChartCursorGroup();
const cards=panels.map(panel=>{
    const card=text('section','');card.className='imo-card';card.append(text('h3',panel.title));
    const links=text('nav','');for(const metric of panel.metrics){const link=text('a',metric);link.href='metrics?'+new URLSearchParams({query:formatQuery({metric:metricPrefix+metric,filters})});links.append(link);}card.append(links);
    const host=text('div','');card.append(host);$('cards').append(card);
    const chart=createMetricChart(host,{cursorGroup,plotLeft:64,legend:true,settings:{type:panel.type||'line',height:240,unit:panel.unit||'number',format:'{metric}'},onPin:pause,onRangeChange:({from,to})=>{pause();fixed=[from,to];draw();}});
    return {panel,chart};
});
function draw(){
    const end=fixed?fixed[1]:series.length?Math.max(...series.map(s=>s.end)):Date.now(),begin=fixed?fixed[0]:end-Number($('period').value)*1000;
    for(const {panel,chart} of cards)chart.setData({series:series.filter(s=>panel.metrics.includes(s.queryId)).map(s=>({...s,format:panel.names?.[s.queryId]||'{metric}'})),begin,end,title:panel.title,emptyText:'No retained data. Check that inmemory_metrics. is allowed in the registry.'});
}
const labels=values=>(values||[]).map(label=>label.name+'='+label.value).join(', ');
function entries(id,values){
    $(id).replaceChildren();
    for(const [label,value] of values)$(id).append(text('dt',label),text('dd',value===undefined?'Unavailable':String(value)));
}
const lineColumns=[
    {title:'ID',value:r=>r.line.id},
    {title:'Line',value:r=>r.line.name},
    {title:'Metrics',value:r=>r.names.join(', ')},
    {title:'Series',value:r=>r.line.field_count??r.line.fields.length,descending:true},
    {title:'Labels',value:r=>r.lineLabels},
    {title:'Frontend',value:r=>r.line.frontend},
    {title:'Chunks',value:r=>r.line.chunks,descending:true},
    {title:'State',value:r=>r.state},
];
const lineCollator=new Intl.Collator(undefined,{numeric:true});
let sortColumn=lineColumns[0],sortDirection=1;
if(poolPage){
    const header=$('line-head');
    for(const column of lineColumns){
        const cell=text('th',''),button=text('button',column.title);
        cell.scope='col';
        button.type='button';
        if(column===sortColumn)cell.setAttribute('aria-sort','ascending');
        button.addEventListener('click',()=>{
            if(column===sortColumn)sortDirection=-sortDirection;
            else sortDirection=column.descending?-1:1;
            sortColumn=column;
            header.querySelector('[aria-sort]').removeAttribute('aria-sort');
            cell.setAttribute('aria-sort',sortDirection===1?'ascending':'descending');
            drawLines();
        });
        cell.append(button);
        header.append(cell);
    }
}
function drawLines(){
    if(!data)return;
    const filter=$('filter'),truncated=data.lines.some(line=>line.fields_truncated);
    let note=$('fields-note');
    if(truncated&&!note){
        note=text('p','Some series counts are incomplete. Metric-name search only covers the fields returned by the server.');
        note.id='imo-fields-note';note.setAttribute('role','status');filter.after(note);
    }
    if(note)note.hidden=!truncated;
    const needle=filter.value.toLowerCase(),rows=document.createDocumentFragment();
    const hideClosed=$('hide-closed').checked;
    const matches=[];
    for(const line of data.lines){
        if(hideClosed&&line.closed)continue;
        if(selectedLine!==null&&line.id!==selectedLine)continue;
        const names=line.fields.map(field=>field.name),lineLabels=labels(line.labels);
        if(![line.name,...names,lineLabels].join(' ').toLowerCase().includes(needle))continue;
        const state=(line.closed?'Closed':'Active')+(line.readable?'':' / Unsupported');
        const match={line,names,lineLabels,state};
        match.sortValue=sortColumn.value(match);
        matches.push(match);
    }
    matches.sort((a,b)=>{
        const x=a.sortValue,y=b.sortValue;
        if((x==='')!==(y===''))return x===''?1:-1;
        const order=typeof x==='number'?x-y:lineCollator.compare(x,y);
        return sortDirection*order||a.line.id-b.line.id;
    });
    for(const {line,names,lineLabels,state} of matches){
        const key='line-'+line.id,row=document.createElement('tr'),name=text('td',line.name),dot=text('span','');
        dot.className='ymc-dot';dot.style.background=allocation.getColor(key);name.prepend(dot);
        row.addEventListener('pointerenter',()=>allocation.highlight(key));
        row.addEventListener('pointerleave',()=>allocation.highlight(null));
        const metrics=document.createElement('td');
        for(const metric of names){
            const link=text('a',metric);link.href='metrics?'+new URLSearchParams({metric});metrics.append(link);
        }
        row.append(text('td',line.id),name,metrics,text('td',line.fields_truncated?line.fields.length+'+':line.field_count??line.fields.length),text('td',lineLabels),text('td',line.frontend),
            text('td',line.chunks??'Unavailable'),text('td',state));
        rows.append(row);
    }
    $('lines').replaceChildren(rows);
    $('empty').hidden=$('lines').childElementCount>0;
}
const number=value=>value.toLocaleString();
const bytes=value=>value>=1048576?number(value/1048576)+' MiB':value>=1024?number(value/1024)+' KiB':number(value)+' B';
const routing=pool=>pool.prefixes.length?pool.prefixes.join(', '):'Unmatched metrics';
const storage=pool=>pool.storage==='shmem'?'Shared memory':'Heap';
function summary(values){
    $('summary').replaceChildren(...values.map(([label,value])=>{
        const item=text('div',label+' · '+value);item.className='imo-summary-item';return item;
    }));
}
function drawRegistry(){
    const c=data.config,s=data.stats;
    const total=data.pools.reduce((n,p)=>n+p.total_chunks,0);
    summary([['Pools',data.pools.length],['Memory budget',bytes(c.memory_bytes)],['Used chunks',number(s.used_chunks)+' / '+number(total)],['Append failures',number(s.append_failures_total)]]);
    $('pools').replaceChildren();
    for(const pool of data.pools){
        const row=document.createElement('tr'),cell=document.createElement('td'),link=text('a',pool.name);
        link.href='metrics?'+new URLSearchParams({page:'pool',pool:pool.name});cell.append(link);
        if(pool.name==='default'||pool.prefixes.includes('monium.')){
            const description=text('small',pool.name==='default'?'Fallback for unmatched prefixes':'15-second counter and histogram samples');
            cell.append(description);
        }
        const used=text('td',number(pool.used_chunks)+' / '+number(pool.total_chunks));
        const bar=document.createElement('progress');bar.max=pool.total_chunks||1;bar.value=pool.used_chunks;bar.setAttribute('aria-label',pool.name+' chunk usage');used.append(bar);
        row.append(cell,text('td',routing(pool)),text('td',storage(pool)),text('td',bytes(pool.memory_bytes)),text('td',bytes(pool.chunk_size_bytes)),used,text('td',number(pool.free_chunks)),text('td',number(pool.open_lines)),text('td',number(pool.closed_lines)));
        $('pools').append(row);
    }
    entries('config',[['Memory budget',bytes(c.memory_bytes)],['Pending request limit',c.max_pending_requests],['Allowed prefixes',c.allowed_prefixes.join(', ')||'All'],['Common labels',labels(data.common_labels)||'None']]);
    entries('storage',[['Committed bytes',number(s.committed_bytes)],['Free chunks',number(s.free_chunks)],['Sealed chunks',number(s.sealed_chunks)],['Writable chunks',number(s.writable_chunks)],['Retiring chunks',number(s.retiring_chunks)]]);
}
function drawPool(){
    const pool=data.pools.find(p=>p.name===poolName);
    if(!pool)throw Error('Unknown metric pool');
    summary([['Used chunks',number(pool.used_chunks)+' / '+number(pool.total_chunks)],['Free chunks',number(pool.free_chunks)],['Active lines',number(pool.open_lines)],['Closed lines',number(pool.closed_lines)]]);
    entries('config',[['Metric prefixes',routing(pool)],['Storage',storage(pool)],['Memory budget',bytes(pool.memory_bytes)],['Chunk size',bytes(pool.chunk_size_bytes)],['Line limit',number(pool.max_lines)]]);
    allocation.setData({capacity:pool.total_chunks,free:pool.free_chunks,segments:data.lines.map(line=>({key:'line-'+line.id,lineId:line.id,name:line.name,label:line.name+' (#'+line.id+')',value:line.chunks}))});
    drawLines();
}
async function refresh(){
    clearTimeout(timer);controller?.abort();controller=new AbortController();const current=++version;
    $('status').textContent='Loading metrics...';$('status').className='';
    try{
        const response=await client.queryMany(queries,{seconds:$('period').value,signal:controller.signal});
        if(current!==version)return;
        data=response.catalog;
        series=response.series;
        if(poolPage)drawPool();else drawRegistry();
        draw();
        $('status').textContent='Updated '+new Date(data.timestamp_ms).toLocaleTimeString();
    }catch(error){if(error.name==='AbortError')return;$('status').className='imo-error';$('status').textContent=error.message+(data?' · Showing last successful data (stale)':'');}
    finally{if(current===version&&$('live').checked&&!fixed)timer=setTimeout(refresh,2000);}
}
$('refresh').addEventListener('click',refresh);$('filter')?.addEventListener('input',()=>{selectedLine=null;drawLines();});
$('hide-closed')?.addEventListener('change',drawLines);
$('now').addEventListener('click',()=>{fixed=null;refresh();});
$('period').addEventListener('change',()=>{fixed=null;refresh();});
$('live').addEventListener('change',()=>{clearTimeout(timer);if($('live').checked){fixed=null;refresh();}});
window.addEventListener('pagehide',event=>{++version;clearTimeout(timer);controller?.abort();if(!event.persisted){if(allocation)allocation.destroy();for(const {chart} of cards)chart.destroy();}});
window.addEventListener('pageshow',event=>{if(event.persisted)refresh();});
refresh();

const palette=['#2678bc','#e77b28','#42a16c','#9062c4','#d45575','#399b9b','#a28735','#647aa6'];
const numeric=v=>v===null||v===undefined?null:Number.isFinite(Number(v))?Number(v):null;
const labelText=ls=>(ls||[]).map(l=>l.name+'='+l.value).join(', ');
const labelKey=labels=>labels.map(({name,value})=>[name,value]).sort((a,b)=>a[0]<b[0]?-1:a[0]>b[0]?1:0);
const color=(k,line)=>{const pool=(line.labels||[]).find(l=>l.name==='pool_id');if(pool&&/^\d+$/.test(pool.value))return palette[Number(pool.value)%palette.length];let h=0;for(const c of k)h=(h*31+c.charCodeAt(0))>>>0;return palette[h%palette.length];};
export function parseQuery(source) {
  if(source.length>2048)throw Error('Query is limited to 2048 characters.');
  let rest=source.trim();const metric=/^(?:"(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z0-9_./-]*)/.exec(rest);
  if(!metric)throw Error('Expected a metric field name.');
  const name=metric[0].startsWith('"')?JSON.parse(metric[0]):metric[0];
  if(!name||name.length>256)throw Error('Expected a metric field name.');
  rest=rest.slice(metric[0].length).trim();const filters=[];
  if(!rest)return {metric:name,filters};
  if(!rest.startsWith('{')||!rest.endsWith('}'))throw Error('Expected label filters inside { ... }.');
  rest=rest.slice(1,-1).trim();
  while(rest){
   const token=/^("(?:\\.|[^"\\])*"|[A-Za-z_][A-Za-z0-9_.-]*)\s*(!==|==|!=|=)\s*("(?:\\.|[^"\\])*")/.exec(rest);
   if(!token)throw Error('Expected label operator "value". Operators: ==, !==, =, !=.');
   let label,value;try{label=token[1][0]==='"'?JSON.parse(token[1]):token[1];value=JSON.parse(token[3]);}catch(e){throw Error('Invalid quoted string.');}
   if(!label||label.length>128||value.length>256)throw Error('Label names are limited to 128 characters, values to 256.');
   if(filters.length===12)throw Error('At most 12 label filters are allowed.');
   filters.push({label,op:token[2],value});rest=rest.slice(token[0].length).trim();
   if(rest){if(rest[0]!==',')throw Error('Expected a comma between filters.');rest=rest.slice(1).trim();if(!rest)throw Error('Expected a filter after the comma.');}
  }
  return {metric:name,filters};
 }
export function formatQuery(query){const name=/^[A-Za-z_][A-Za-z0-9_./-]*$/.test(query.metric)?query.metric:JSON.stringify(query.metric);return name+'{'+query.filters.map(f=>JSON.stringify(f.label)+f.op+JSON.stringify(f.value)).join(', ')+'}';}
 // Matching is per Unicode code point: '?' matches one code point, '*' any run of code points.
 function globMatch(value,pattern){
  const chars=Array.from(value);
  return pattern.split('|').some(part=>{const mask=Array.from(part);let i=0,j=0,star=-1,retry=0;
   // A pattern star is a wildcard even when the current value character is '*'.
   while(i<chars.length){if(mask[j]==='*'){star=j++;retry=i;}else if(j<mask.length&&(mask[j]==='?'||mask[j]===chars[i])){i++;j++;}else if(star>=0){j=star+1;i=++retry;}else return false;}
   while(mask[j]==='*')j++;return j===mask.length;
  });
 }
export function queryMatches(labels,filters){
  const map=new Map(labels.map(l=>[l.name,l.value]));
  return filters.every(f=>{const exists=map.has(f.label),value=map.get(f.label),negative=f.op==='!='||f.op==='!==';
   const match=exists&&(f.op==='=='||f.op==='!=='?value===f.value:globMatch(value,f.value));return negative?!match:match;});
 }

// Saved queries from before service-qualified names may span several services.
function makeMetricMatcher(metric,lines){
 const exact=(field,name=field.name)=>name===metric;
 if(!metric.startsWith('monium.')||lines.some(line=>line.fields.some(field=>exact(field))))return exact;
 return (field,name=field.name)=>{
  if(!name.startsWith('monium.'))return false;
  const labels=field.labels;
  const histogram=labels.at(-1)?.name==='upper_bound'&&labels.at(-2)?.name==='histogram_type';
  const sensor=labels.at(histogram?-3:-1)?.value;
  const service=labels.find(label=>label.name==='counters')?.value;
  if(!sensor||!service||name!=='monium.'+service)return false;
  const prefix=histogram?(labels.at(-2).value==='rate'?'histogram_rate.':'histogram.'):'';
  return metric==='monium.'+prefix+sensor;
 };
}

export function metricMatcher(metric,lines){
 const matches=makeMetricMatcher(metric,lines);
 return field=>matches(field);
}

export function createInMemoryMetricsClient({endpoint}){
 async function request({line,seconds=300,signal}={}){
  const url=new URL(endpoint,location.href);url.searchParams.set('format','json');url.searchParams.set('seconds',seconds);if(line)url.searchParams.set('line',line);else url.searchParams.delete('line');
  const response=await fetch(url,{signal,cache:'no-store',credentials:'same-origin'}),data=await response.json();if(!response.ok)throw Error(data.error||'HTTP '+response.status);return data;
 }
 async function queryMany(queries,{seconds=300,signal,catalog}={}){
  if(queries.length>8)throw Error('At most 8 queries are allowed.');
  for(let attempt=0;attempt<2;attempt++){
   if(!catalog||attempt)catalog=await request({seconds,signal});
   const result=await readHistories(queries,catalog,seconds,signal);
   if(result)return result;
  }
  throw Error('Metrics instance changed while loading history. Refresh to retry.');
 }
 async function readHistories(queries,catalog,seconds,signal){
  const common=catalog.common_labels||[],result=[],details=new Map();let limited=false;
  // Prefer live series when the display limit applies. Closed storage pages can
  // still contribute earlier samples of the same logical counter series.
  const begin=catalog.begin_ms??(catalog.timestamp_ms-seconds*1000);
  const lines=(catalog.history_lines??catalog.lines).filter(line=>!(line.closed&&line.closed_at_ms<begin)).sort((a,b)=>
   Number(!!a.closed)-Number(!!b.closed)||(b.closed_at_ms||0)-(a.closed_at_ms||0));
  for(const [queryIndex,query] of queries.entries()){
   if(result.length>=64&&limited)break;
   const matchesMetric=makeMetricMatcher(query.metric,lines);
   const selected=new Map(),limit=Math.min(16,64-result.length);
   let hasSelectedHistory=false;
   for(const line of lines){
    if(selected.size>=limit&&limited&&!hasSelectedHistory)break;
    const sampled=line.name.startsWith('monium.page.')&&line.frontend==='group';
    const mergeHistory=sampled||line.name.startsWith('inmemory_metrics.');
    if(selected.size>=limit&&limited&&!mergeHistory)continue;
    for(const [index,field] of line.fields.entries()){
     // Once the display limit is known, only already selected merged histories can still grow.
     if(selected.size>=limit&&limited&&(!mergeHistory||!hasSelectedHistory))break;
     const metric=field.name;
     if(!matchesMetric(field,metric))continue;
     const labels=[...common,...line.labels,...field.labels];
     if(!queryMatches(labels,query.filters))continue;
     const id=mergeHistory?JSON.stringify([metric,labels.map(l=>[l.name,l.value]).sort(([a],[b])=>a.localeCompare(b))]):JSON.stringify([line.id,index]);
     if(!selected.has(id)){
      if(selected.size>=limit){limited=true;continue;}
      hasSelectedHistory||=mergeHistory;
      selected.set(id,{line,metric,fieldLabels:field.labels,labels,sampled,mergeHistory,parts:[]});
     }
     selected.get(id).parts.push({lineId:line.id,index});
    }
   }
   const occurrences=new Map();
   for(const [id,{line,metric,fieldLabels,labels:labelValues,sampled,mergeHistory,parts}] of selected){
    // Visit the preferred (live or most recently closed) page last so it
    // wins if multiple generations contain the same sampling timestamp.
    const samples=new Map(),points=[],intervals=[];let end=catalog.timestamp_ms??0,truncated=false,closed=line.closed;
    for(const {lineId,index} of parts.reverse()){
     if(!details.has(lineId))details.set(lineId,await request({line:lineId,seconds,signal}));
     const detail=details.get(lineId);
     if(detail.instance_id!==catalog.instance_id)return null;
     const row=detail.lines[0];
     end=Math.max(end,detail.timestamp_ms);
     if(!row)continue;
     if(lineId===line.id)closed=row.closed??line.closed;
     truncated||=!!row.truncated;
     if(mergeHistory&&line.frontend==='on_change'&&row.points.length){
      const start=row.points.reduce((first,p)=>Math.min(first,p.timestamp_ms),Infinity);
      intervals.push({start,end:row.closed?row.closed_at_ms:Infinity});
     }
     for(const p of row.points){
      const point={time:p.timestamp_ms,raw:p.values[index],value:numeric(p.values[index])};
      if(mergeHistory)samples.set(point.time,point);
      else points.push(point);
     }
    }
    if(mergeHistory){
     // An on-change value covers the lifetime of its writer, including quiet periods.
     // Merge overlapping lifetimes before marking time with no writer.
     intervals.sort((a,b)=>a.start-b.start);
     let coveredUntil;
     for(const interval of intervals){
      if(coveredUntil!==undefined&&interval.start>coveredUntil+1){
       samples.set(coveredUntil+1,{time:coveredUntil+1,value:null,raw:null});
      }
      coveredUntil=Math.max(coveredUntil??interval.end,interval.end);
     }
     if(!closed&&Number.isFinite(coveredUntil)&&coveredUntil<end){
      samples.set(coveredUntil+1,{time:coveredUntil+1,value:null,raw:null});
     }
     for(const point of [...samples.values()].sort((a,b)=>a.time-b.time)){
      // The sampler ticks every 15 seconds. Leave a gap for a missed tick.
      const last=points.at(-1);
      if(sampled&&last&&point.time-last.time>22500)points.push({time:last.time+15000,value:null,raw:null});
      points.push(point);
     }
    }
    let k=JSON.stringify([query.id,id]);
    if(!mergeHistory){
     // Physical line IDs and field indexes address history, not series settings.
     const identity=JSON.stringify([query.id,query.metric,line.name,labelKey(line.labels),labelKey(fieldLabels)]);
     // Identically labelled fields remain separate by occurrence, as in main.
     const occurrence=occurrences.get(identity)??0;
     k=identity+'|'+occurrence;
     occurrences.set(identity,occurrence+1);
    }
    const labels=labelText(labelValues),queryLabel=String.fromCharCode(65+queryIndex);
    result.push({key:k,queryId:query.id,color:queries.length===1?color(k,{...line,labels:labelValues}):palette[result.length%palette.length],
     name:line.name,metric,queryLabel,labelValues,labels,display:queryLabel+' · '+metric+(labels?' · '+labels:''),
     step:line.frontend==='on_change',readable:line.readable,closed,truncated,end,points});
   }
  }
  return {catalog,series:result,limited};
 }
 return {request,queryMany};
}

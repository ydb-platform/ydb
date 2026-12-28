import {test} from 'node:test';
import assert from 'node:assert/strict';
import {prepareChartKitSeries, formatSeriesName, formatMetricValue, seriesStats, chartPointAt} from '../chart.js';
const point=(time,value)=>({time,value,raw:String(value)});
const line=(key,values,extra={})=>({key,display:key,color:'#2678bc',points:values.map(([t,v])=>point(t,v)),...extra});

test('align sampled and on-change lines without inventing values outside retention',()=>{
 const data=prepareChartKitSeries([
  line('sample',[[10,2],[20,4]]),
  line('step',[[0,5],[15,7]],{step:true}),
 ],5,25);
 assert.deepEqual(data.timeline,[5,5,10,10,15,15,20,20,25,25]);
 assert.deepEqual(data.graphs[0].data,[null,null,2,2,3,3,4,4,null,null]);
 assert.deepEqual(data.graphs[1].data,[5,5,5,5,5,7,7,7,7,7]);
});
test('explicit nulls and closed on-change history remain gaps',()=>{
 const data=prepareChartKitSeries([line('state',[[0,1],[10,null],[20,2],[30,3]],{step:true,closed:true})],0,40);
 assert.deepEqual(data.graphs[0].data,[null,1,1,null,null,2,2,3,null,null]);
});
test('a closed on-change average stops at the last timestamp',()=>{
 const s=line('state',[[0,2],[10,8],[30,20]],{step:true,closed:true});
 assert.equal(seriesStats(s,5,35).avg,(2*5+8*20)/25);
 assert.equal(seriesStats({...s,closed:false},5,35).avg,9);
});
test('a window after a closed on-change history has no average',()=>{
 const s=line('state',[[10,2],[30,20]],{step:true,closed:true});
 assert.equal(seriesStats(s,35,40).avg,null);
 assert.equal(seriesStats({...s,closed:false},35,40).avg,20);
});
for(const [before,after] of [[2,8],[8,2]]){
 test(`step extrema at the left boundary of a ${before} to ${after} change`,()=>{
  const s=line('state',[[0,before],[5000,after],[30000,after]],{step:true});
  for(const [begin,min,max] of [[4999,2,8],[5000,after,after],[5001,after,after]]){
   const stats=seriesStats(s,begin,20000);
   assert.deepEqual([stats.min,stats.max],[String(min),String(max)],`begin=${begin}`);
  }
 });
}
test('a gap beginning at the left boundary has no step extrema',()=>{
 const s=line('state',[[0,2],[5000,null],[30000,8]],{step:true});
 const stats=seriesStats(s,5000,20000);
 assert.deepEqual([stats.min,stats.max],[null,null]);
});
test('area thickness is the original value with separate positive and negative stacks',()=>{
 const data=prepareChartKitSeries([
  line('a',[[0,2],[10,-3]],{type:'area',step:true}),
  line('b',[[0,4],[10,-5]],{type:'area',step:true}),
 ],0,20);
 assert.equal(data.graphs[4].data[1],6);
 assert.equal(data.graphs[5].data[1],2);
 assert.equal(data.graphs[6].data[3],-8);
 assert.equal(data.graphs[7].data[3],-3);
 assert.deepEqual(data.bands[2].series,[4,3]);
 assert.deepEqual(data.bands[3].series,[1,2]);
});
test('ordinary filled lines do not join the area stack',()=>{
 const data=prepareChartKitSeries([line('filled',[[0,2],[10,3]],{fill:true}),line('plain',[[0,4],[10,5]])],0,10);
 assert.equal(data.graphs[0].type,'area');
 assert.equal(data.graphs[0].color,'#2678bc2e');
 assert.equal(data.graphs[1].type,'line');
 assert.deepEqual(data.bands,[]);
});
test('exact text and name templates are independent of aligned plotting data',()=>{
 const s=line('counter',[[0,1],[10,2]],{metric:'counter',labelValues:[{name:'pool',value:'Batch'}]});s.points[1].raw='9007199254740993';
 assert.equal(formatSeriesName(s,'{metric}: {pool}'),'counter: Batch');
 assert.equal(seriesStats(s,0,10).last,'9007199254740993');
});

test('an isolated sampled point stays visible as a dot',()=>{
 const data=prepareChartKitSeries([line('single',[[5,2]])],0,10);
 assert.equal(data.graphs[0].type,'dots');
 assert.deepEqual(data.extent,[0,2]);
});
test('disjoint histories cannot multiply aligned data without a bound',()=>{
 const input=Array.from({length:64},(_,s)=>line('s'+s,Array.from({length:1000},(_,i)=>[i*64+s,i===500?null:1]),{type:'area'}));
 const data=prepareChartKitSeries(input,0,64000);
 assert.equal(data.sampled,true);
 assert.ok(data.graphs.reduce((n,g)=>n+g.data.length,0)<=1000000);
 assert.ok(data.graphs[0].data.some((v,i)=>v===null&&data.timeline[i]>31900&&data.timeline[i]<32200));
});

test('DDisk units preserve IOPS and IEC throughput',()=>{
 assert.equal(formatMetricValue(2048,{unit:'bytesPerSecond',precision:0}),'2 KiB/s');
 assert.equal(formatMetricValue(8,{unit:'iops',precision:0}),'8 ops/s');
});
test('explicit area outlines follow the top of the stack',()=>{
 const data=prepareChartKitSeries([
  line('a',[[0,2],[10,3]],{type:'area',width:1.5}),
  line('b',[[0,4],[10,5]],{type:'area',width:1.5}),
 ],0,10);
 assert.equal(data.graphs[2].lineWidth,1.5);
 assert.equal(data.graphs[2].data.at(-1),8);
 assert.equal(data.graphs[2].color,'#2678bc');
 assert.equal(data.bands[1].fill,'#2678bc59');
});
test('isolated samples separated by gaps stay visible',()=>{
 const data=prepareChartKitSeries([line('points',[[0,2],[10,null],[20,3]])],0,20);
 assert.equal(data.graphs[0].type,'dots');
 const mixed=prepareChartKitSeries([line('mixed',[[0,2],[10,3],[20,null],[30,4]])],0,30);
 assert.equal(mixed.graphs[1].type,'dots');
 assert.deepEqual(mixed.graphs[1].data.filter(x=>x!==null),[4,4]);
});

test('closed step tooltip and statistics stop at the retained closure boundary',()=>{
 const s=line('closed',[[0,1],[10,3],[20,3]],{step:true,closed:true});
 assert.equal(chartPointAt(s,20).raw,'3');
 assert.equal(chartPointAt(s,21),null);
 assert.equal(seriesStats(s,0,100).avg,2);
 assert.equal(seriesStats(s,0,100).last,null);
 assert.deepEqual(seriesStats(s,30,100),{last:null,min:null,max:null,avg:null,count:0});
 assert.equal(seriesStats(s,5,15).avg,2);
 assert.equal(seriesStats(s,5,15).last,'3');
});
test('open step histories continue and empty closed histories remain empty',()=>{
 const open=line('open',[[0,1],[10,3]],{step:true});
 assert.equal(chartPointAt(open,100).raw,'3');
 assert.equal(seriesStats(open,20,100).avg,3);
 assert.equal(seriesStats(open,20,100).last,'3');
 const empty=line('empty',[],{step:true,closed:true});
 assert.equal(chartPointAt(empty,100),null);
 assert.deepEqual(seriesStats(empty,0,100),{last:null,min:null,max:null,avg:null,count:0});
});

for(const [a,b,crossing] of [[2,-2,30],[-2,2,30],[3,-1,40],[-1,3,20]]){
 test(`sampled area ${a} to ${b} meets both stacks at zero`,()=>{
  const data=prepareChartKitSeries([
   line('lower',[[10,a],[50,b]],{type:'area'}),
   line('upper',[[10,1],[50,1]],{type:'area'}),
  ],0,60);
  assert.deepEqual(data.timeline,[0,0,10,10,crossing,crossing,50,50,60,60]);
  const [positive,,negative,,upper,base]=data.graphs;
  assert.deepEqual(positive.data,[null,null,a>0?a:null,a>0?a:null,0,0,b>0?b:null,b>0?b:null,null,null]);
  assert.deepEqual(negative.data,[null,null,a<0?a:null,a<0?a:null,0,0,b<0?b:null,b<0?b:null,null,null]);
  assert.deepEqual(base.data.slice(3,7),[Math.max(0,a),0,0,Math.max(0,b)]);
  assert.deepEqual(upper.data.slice(4,6),[1,1]);
 });
}

test('a zero in an upper area joins positive and negative layers at their own bases',()=>{
 const data=prepareChartKitSeries([
  line('plus',[[10,4],[50,4]],{type:'area'}),
  line('minus',[[10,-3],[50,-3]],{type:'area'}),
  line('upper',[[10,2],[30,0],[50,-2]],{type:'area'}),
 ],10,50);
 assert.deepEqual(data.graphs.slice(4).map(g=>g.data[2]),[4,4,-3,-3]);
});

test('a fractional crossing inside a zoomed window is a shared zero, not a retained sample',()=>{
 const start=1700000000000;
 const s=line('raw',[[start,1],[start+1000,-2]],{type:'area'});
 const data=prepareChartKitSeries([s],start+100,start+900);
 assert.equal(data.timeline[2],start+1000/3);
 for(const graph of data.graphs)assert.deepEqual(graph.data.slice(2,4),[0,0]);
 assert.equal(s.points.length,2);
 assert.equal(prepareChartKitSeries([s],start+400,start+900).timeline.length,4);
});

test('no synthetic transitions across gaps, steps or ordinary lines',()=>{
 const gap=line('gap',[[10,2],[25,null],[50,-2]],{type:'area'});
 const data=prepareChartKitSeries([gap],0,60);
 assert.deepEqual(data.timeline,[0,0,10,10,25,25,50,50,60,60]);
 for(const graph of data.graphs)assert.deepEqual(graph.data.slice(4,6),[null,null]);
 for(const options of [{type:'area',step:true},{type:'line',fill:true}]){
  assert.deepEqual(prepareChartKitSeries([line('sample',[[10,2],[50,-2]],options)],0,60).timeline,[0,0,10,10,50,50,60,60]);
 }
});

for(const [a,b] of [[1,-1e9],[-1e9,1],[-1,1e9],[1e9,-1]]){
 test(`epoch rounding keeps the long side of the ${a} to ${b} crossing`,()=>{
  const start=1700000000000,end=start+1000;
  const s=line('raw',[[start,a],[end,b]],{type:'area'});
  const {timeline,graphs}=prepareChartKitSeries([s],start,end);
  const crossing=timeline[2];
  assert.ok(crossing>start&&crossing<end);
  assert.deepEqual(timeline,[start,start,crossing,crossing,end,end]);
  const [left,right]=a>0?[graphs[0],graphs[2]]:[graphs[2],graphs[0]];
  assert.deepEqual(left.data,[a,a,0,0,null,null]);
  assert.deepEqual(right.data,[null,null,0,0,b,b]);
  assert.ok((Math.abs(a)>Math.abs(b)?crossing-start:end-crossing)>999);
  assert.deepEqual(s.points,[point(start,a),point(end,b)]);
 });
}

import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {label,median,simulateRetry,validateReport,workbenchRoute,parseWorkbenchRoute,selectRecordedRun,buildCrashCase,pairedQuietWait,summarizeRetry} from '../web/model.js';

test('bounded retry plan respects dispatch spacing and exponential backoff',()=>{
  const events=simulateRetry([7,1],{rate:10,backoff:250,ceiling:3,dependency:'transient'});
  assert.deepEqual(events.map(({id,when,result})=>[id,when,result]),[
    [1,0,'retry'],[7,100,'retry'],[1,250,'completed'],[7,350,'completed'],
  ]);
});
test('permanent failures finish after the configured attempt budget',()=>{
  const events=simulateRetry([1],{rate:5,backoff:80,ceiling:3,dependency:'failed'});
  assert.deepEqual(events.map(({when,result})=>[when,result]),[[0,'retry'],[200,'retry'],[400,'dead']]);
});
test('reports prove job counts and attempt history without inventing milestones',()=>{
  const report=validateReport(JSON.parse(readFileSync(new URL('../benchmarks/jobs-arm64.json',import.meta.url))));
  let jobs=0;
  for(const run of report.trials){
    assert.equal(run.job_ledger.length,run.offered);
    assert.equal(run.job_ledger.filter(j=>j.state==='completed').length,run.completed);
    assert.equal(run.job_ledger.filter(j=>j.state==='dead').length,run.dead_lettered);
    for(const job of run.job_ledger){
      assert.equal(job.attempt_trace.filter(e=>e.kind==='claimed').length,job.attempts);
      jobs++;
    }
  }
  assert.equal(jobs,3370);
});
test('invalid source reports fail clearly',()=>{
  assert.throws(()=>validateReport({schema_version:2,scenarios:[],trials:[]}));
  assert.throws(()=>validateReport({schema_version:2,scenarios:[{name:'test'}],trials:[{scenario:'elsewhere',policy:'fair',seed:42,samples:[]}]}));
  assert.equal(label('toString'),'toString');
  assert.equal(median([null,5,1,9]),5);
});


test('landing hover reveal meets at the selected sample without changing source data',async()=>{
  const {revealAt}=await import('../web/vendor/evilcharts-hover-reveal.js');
  const values=Object.freeze([1,2,3,4]);
  assert.deepEqual(revealAt(values,1),[[1,2,null,null],[null,2,3,4]]);
});

test('recording links select the exact run and preserve the sample time',()=>{
  const report=JSON.parse(readFileSync(new URL('../benchmarks/suite-arm64.json',import.meta.url)));
  const route=workbenchRoute('overview',{scenario:'noisy-tenant',policy:'fixed',seed:42,at:1060});
  const {view,params}=parseWorkbenchRoute(route);
  const run=selectRecordedRun(report,params);
  assert.equal(view,'overview');
  assert.equal(run.policy,'fixed');
  assert.equal(run.seed,42);
  assert.ok(run.samples.some(sample=>sample.at_ms===Number(params.get('at'))));
  params.set('seed','This seed does not exist');
  assert.equal(selectRecordedRun(report,params),undefined);
});

test('the crash walkthrough follows the actual job identified by the recorded crash',()=>{
  const ledger=JSON.parse(readFileSync(new URL('../benchmarks/jobs-arm64.json',import.meta.url)));
  const {job,steps}=buildCrashCase(ledger);
  assert.equal(job.id,120);
  assert.equal(job.effects,1);
  assert.equal(job.attempts,2);
  assert.deepEqual(steps.map(({kind,at})=>[kind,at]),[
    ['claimed',1002],['worker-killed-after-effect',1024],['lease-expired',1560],
    ['claimed',1564],['acknowledged',1585],
  ]);
  assert.equal(buildCrashCase({trials:[]}),null);
});

test('benchmark comparisons include only matched seeds with recorded waits',()=>{
  const report=JSON.parse(readFileSync(new URL('../benchmarks/suite-arm64.json',import.meta.url)));
  assert.deepEqual(pairedQuietWait(report,'noisy-tenant'),[
    {seed:42,fair:15,fixed:2215},{seed:43,fair:17,fixed:2186},{seed:44,fair:20,fixed:2207},
  ]);
  assert.deepEqual(pairedQuietWait({trials:report.trials.filter(run=>run.policy==='fair')},'noisy-tenant'),[]);
});

test('retry rate comparison isolates first-second dispatches and terminal outcomes',()=>{
  const simulate=rate=>summarizeRetry(simulateRetry([1,2,3],{rate,backoff:250,ceiling:2,dependency:'transient'}));
  assert.deepEqual(simulate(2),{firstSecond:2,completed:3,dead:0,lastDispatch:2500});
  assert.deepEqual(simulate(1),{firstSecond:1,completed:3,dead:0,lastDispatch:5000});
});

test('malformed nested recording data is rejected before it reaches a view',()=>{
  const base={schema_version:2,scenarios:[{name:'test'}]};
  const run={scenario:'test',policy:'fair',seed:42,samples:[{at_ms:0},{at_ms:10}]};
  assert.doesNotThrow(()=>validateReport({...base,trials:[run]}));
  for(const bad of [{samples:[{at_ms:5},{at_ms:1}]},{tenants:[null]},{job_ledger:[{id:1}]},
    {events:[{kind:7,at_ms:12}]}]){
    assert.throws(()=>validateReport({...base,trials:[{...run,...bad}]}),/complete Queue Recovery/);
  }
});

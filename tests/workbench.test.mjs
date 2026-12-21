import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import test from 'node:test';
import {label,median,simulateRetry,validateReport} from '../web/model.js';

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

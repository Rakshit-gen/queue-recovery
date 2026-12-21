export const friendly = Object.freeze({
  'deadline-pressure':'Deadline pressure', 'noisy-tenant':'Noisy tenant',
  'retry-exhaustion':'Retry exhaustion', 'slow-receiver':'Slow receiver', 'worker-crash':'Worker crash',
  'fixed':'Fixed FIFO', 'budgeted-fifo':'Budgeted FIFO', 'budgeted':'Fresh-priority', 'fair':'Tenant round-robin',
  'redis-streams':'Redis Streams', 'redis-streams-fenced':'Guarded Streams', 'jetstream':'NATS JetStream',
  'safe':'Commit first', 'ack-first':'Acknowledge first',
});
export const label = value => Object.hasOwn(friendly,value) ? friendly[value] : String(value);
export const fmtCount = new Intl.NumberFormat('en');
export const count = value => value==null ? '—' : fmtCount.format(value);
export const millis = value => value==null ? '—' : value>=1000 ? (value/1000).toFixed(2)+' s' : count(Math.round(value))+' ms';
export const textTime = value => value==null ? '—' : (value/1000).toFixed(2)+' s';
export const status = Object.freeze({completed:'Completed',dead:'Dead letter',pending:'Pending',missing:'Missing'});
export function median(values) {
  const s=values.filter(Number.isFinite).sort((a,b)=>a-b),i=Math.floor(s.length/2);
  return s.length ? s.length%2 ? s[i] : (s[i-1]+s[i])/2 : null;
}
export function sum(rows, key){return rows.reduce((v,row)=>v+Number(row[key]||0),0);}
export function validateReport(report) {
  const validTimeline = samples => Array.isArray(samples) && samples.length<=3000 &&
    samples.every((point,i)=>Number.isFinite(point?.at_ms) && point.at_ms>=0 &&
      (i===0||point.at_ms>=samples[i-1].at_ms));
  const validOptional = (entries, check) => entries==null ||
    (Array.isArray(entries)&&entries.every(check));
  if(report?.schema_version!==2||report.aborted_reason||!Array.isArray(report.scenarios)||!report.scenarios.length||
    !report.scenarios.every(row=>typeof row?.name==='string'&&
      validOptional(row.receiver_faults,fault=>Number.isFinite(fault?.from_ms)&&Number.isFinite(fault.to_ms)))||
    !Array.isArray(report.trials)||!report.trials.length||!report.trials.every(run=>
      typeof run?.scenario==='string'&&typeof run.policy==='string'&&Number.isSafeInteger(run.seed)&&
      validTimeline(run.samples)&&
      validOptional(run.events,event=>typeof event?.kind==='string'&&Number.isFinite(event.at_ms))&&
      validOptional(run.tenants,tenant=>typeof tenant?.name==='string')&&
      validOptional(run.job_ledger,job=>Number.isSafeInteger(job?.id)&&typeof job.tenant==='string'&&
        validOptional(job.attempt_trace,event=>typeof event?.kind==='string'&&Number.isFinite(event.at_ms))))) {
    throw new Error('Choose a complete Queue Recovery v2 benchmark JSON file.');
  }
  const configs=new Set(report.scenarios.map(row=>row.name));
  if(report.trials.some(row=>!configs.has(row.scenario))){
    throw new Error('The report is missing a scenario used by one of its runs.');
  }
  return report;
}
export function simulateRetry(ids,{rate,backoff,ceiling,dependency}) {
  const pending=ids.map(id=>({id,at:0,attempt:0}));
  const events=[];
  let slot=0;
  while(pending.length){
    pending.sort((a,b)=>a.at-b.at||a.id-b.id);
    const {id,at,attempt}=pending.shift();
    const when=Math.max(slot,at);
    slot=when+1000/rate;
    const attempts=attempt+1;
    const successful=dependency==='healthy'||(dependency==='transient'&&attempts>1);
    const result=successful?'completed':attempts>=ceiling?'dead':'retry';
    events.push({id,when:Math.round(when),attempts,result});
    if(result==='retry')pending.push({id,at:when+Math.min(30000,backoff*2**attempt),attempt:attempts});
  }
  return events;
}

export function workbenchRoute(view, fields = {}) {
  const params = new URLSearchParams(fields).toString();
  return '#' + view + (params ? '?' + params : '');
}

export function parseWorkbenchRoute(hash) {
  const [view, query] = hash.slice(1).split('?', 2);
  return {view, params: new URLSearchParams(query)};
}

export function selectRecordedRun(report, params) {
  const scenario = params.get('scenario');
  const policy = params.get('policy');
  const seed = params.get('seed');
  return report.trials.find(run =>
    run.scenario === scenario && run.policy === policy && String(run.seed) === seed);
}

export function buildCrashCase(report) {
  for (const run of report.trials) {
    if (run.scenario !== 'worker-crash') continue;
    const crash = run.events?.find(event => event.kind === 'worker-killed-after-effect');
    const job = run.job_ledger?.find(entry => entry.id === crash?.job_id);
    if (!job || job.state !== 'completed' || job.effects !== 1 || !job.attempt_trace?.length) continue;
    const descriptions = {
      claimed: 'A worker claimed the job',
      'lease-expired': 'The lease expired',
      acknowledged: 'The queue recorded an acknowledgment',
    };
    const steps = job.attempt_trace.map(event => ({
      kind: event.kind, at: event.at_ms, attempt: event.attempt,
      title: descriptions[event.kind] ?? label(event.kind.replaceAll('-', ' ')),
    }));
    steps.push({
      kind: crash.kind, at: crash.at_ms, attempt: null,
      title: 'The worker was killed after applying the effect',
    });
    steps.sort((a, b) => a.at - b.at);
    return {run, job, steps};
  }
  return null;
}

export function pairedQuietWait(report, scenario) {
  const pairs = new Map();
  for (const run of report.trials) {
    if (run.scenario !== scenario || !['fair', 'fixed'].includes(run.policy)) continue;
    const wait = run.tenants?.find(tenant => tenant.name === 'quiet')?.fresh_queue_p95_ms;
    if (!Number.isFinite(wait)) continue;
    if (!pairs.has(run.seed)) pairs.set(run.seed, {seed: run.seed});
    pairs.get(run.seed)[run.policy] = wait;
  }
  return [...pairs.values()].filter(row => row.fair != null && row.fixed != null).sort((a, b) => a.seed - b.seed);
}

export function summarizeRetry(schedule) {
  return {
    firstSecond: schedule.filter(event => event.when < 1000).length,
    completed: schedule.filter(event => event.result === 'completed').length,
    dead: schedule.filter(event => event.result === 'dead').length,
    lastDispatch: schedule.at(-1)?.when ?? null,
  };
}

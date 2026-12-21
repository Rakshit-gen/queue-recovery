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
  if(report?.schema_version!==2||report.aborted_reason||!Array.isArray(report.scenarios)||!report.scenarios.length||
    !Array.isArray(report.trials)||!report.trials.length||report.trials.some(r=>!Array.isArray(r.samples)||
      r.samples.length>3000||r.samples.some(point=>!Number.isFinite(point?.at_ms))||
      typeof r.scenario!=='string'||typeof r.policy!=='string'||!Number.isSafeInteger(r.seed))) {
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

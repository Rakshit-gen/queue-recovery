import {createChart} from './chart.js';
import {label,count,millis,textTime,status,median,sum,validateReport,simulateRetry,summarizeRetry,workbenchRoute,parseWorkbenchRoute,selectRecordedRun,buildCrashCase} from './model.js';

const by=id=>document.getElementById(id);
const view=by('view');
const names={overview:'Overview',jobs:'Jobs',dead:'Dead letters',retry:'Retry lab',case:'Follow one job',evidence:'Benchmark evidence'};
const state={route:'overview',scenario:'noisy-tenant',policy:'fair',seed:'42',jobScenario:'retry-exhaustion',jobPolicy:null,jobSeed:null,
  overviewAt:null,caseStep:0,detail:null,chosen:new Set(),query:'',tenant:'all',page:0,evidence:'engines',evidenceRound:'all',
  probe:'handoff',rate:300,condition:'steady-load',retry:{rate:12,backoff:250,ceiling:3,dependency:'transient'},planned:false};
let source,ledger,crashCase,engines,external,failover,chart;
let datasetName='Bundled recordings';

function node(tag,text,cls,attrs){
  const n=document.createElement(tag);
  if(text!==null&&text!==undefined)n.textContent=String(text);
  if(cls)n.className=cls;
  for(const [key,value] of Object.entries(attrs??{}))n.setAttribute(key,String(value));
  return n;
}
function add(parent,tag,text,cls,attrs){const n=node(tag,text,cls,attrs);parent.append(n);return n;}
function button(text,onClick,cls='button',attrs={}) {
  const b=node('button',text,cls,{type:'button',...attrs});
  b.addEventListener('click',onClick);
  return b;
}
function link(text,href,cls){return node('a',text,cls,{href});}
function choice(parent,id,title,options,value,change){
  const wrapper=add(parent,'label',title,'filter',{for:id});
  const select=add(wrapper,'select',null,null,{id});
  for(const item of options){
    const [key,display]=Array.isArray(item)?item:[item,label(item)];
    add(select,'option',display,null,{value:key});
  }
  select.value=String(value);
  select.addEventListener('change',()=>{change(select.value);render(id);});
  return select;
}
function numeric(parent,id,title,value,min,max,change){
  const wrapper=add(parent,'label',title,'filter',{for:id});
  const input=add(wrapper,'input',null,null,{id,type:'number',min,max,value});
  input.addEventListener('change',()=>{
    const next=Math.min(max,Math.max(min,Math.round(input.valueAsNumber)||min));
    input.value=next;
    change(next);
    render(id);
  });
}
function heading(title,description){
  const h=add(view,'header',null,'page-head');
  const lead=add(h,'div');
  add(lead,'h1',title);
  if(description)add(lead,'p',description);
  return h;
}
function panel(parent,title,cls=''){
  const root=add(parent,'section',null,'panel '+cls);
  const head=add(root,'header',null,'panel-title');add(head,'h2',title);
  return [root,head];
}
function metrics(parent,cells){
  const row=add(parent,'div',null,'metrics',{role:'list','aria-label':'Summary metrics'});
  for(const [title,value,warning] of cells){
    const item=add(row,'div',null,'metric',{role:'listitem'});
    add(item,'span',title);add(item,'strong',value,warning?'warn':'');
  }
  return row;
}
function table(parent,headers,rows,desc){
  const wrap=add(parent,'div',null,'table-wrap',{role:'region','aria-label':desc||'Table',tabindex:'0'});
  const table=add(wrap,'table',null,'data-table',{'aria-label':desc||'Data'});
  const tr=add(add(table,'thead'),'tr');
  for(const [title,number] of headers.map(x=>Array.isArray(x)?x:[x,false])){
    add(tr,'th',title,number?'numeric':'',{scope:'col'});
  }
  const body=add(table,'tbody');
  for(const cells of rows){
    const row=add(body,'tr',null,cells.selected?'selected':'');
    cells.forEach((value,i)=>{
      const cell=add(row,'td',null,Array.isArray(headers[i])&&headers[i][1]?'numeric':'');
      if(value instanceof Node)cell.append(value);else cell.textContent=String(value??'—');
    });
  }
  return wrap;
}
const unique=rows=>[...new Set(rows)];
const statusNode=item=>node('span',status[item]??item,'status-text '+(Object.hasOwn(status,item)?item:''));
const jobName=id=>'#'+String(id).padStart(4,'0');
const sorting=(a,b)=>Number(a)-Number(b);
const reportBase='https://github.com/Rakshit-gen/queue-recovery/blob/main/';
const dataPaths={
  runtime:'suite-arm64.json', jobs:'jobs-arm64.json',engines:'engines-arm64.json',external:'external-arm64.json',failover:'failover-arm64.json',
};
const fetchJSON=async path=>{
  const reply=await fetch('./data/'+path);
  if(!reply.ok)throw new Error('Could not load '+path+'.');
  return reply.json();
};
function say(text){
  by('notice').textContent=text;
  by('notice').hidden=!text;
}
function setRoute(route){
  if(!Object.hasOwn(names,route))route='overview';
  if(location.hash==='#'+route){
    state.route=route;render();return;
  }
  location.hash=route;
}
function restoreRoute(){
  const {view: route, params}=parseWorkbenchRoute(location.hash);
  state.route=Object.hasOwn(names,route)?route:'overview';
  say('');
  if(state.route==='overview'){
    state.overviewAt=null;
    if(params.has('scenario')&&source){
      const run=selectRecordedRun(source,params);
      if(run){
        state.scenario=run.scenario;state.policy=run.policy;state.seed=String(run.seed);
        const time=params.get('at');
        const at=/^\d+$/.test(time??'')?Number(time):NaN;
        if(Number.isSafeInteger(at))state.overviewAt=at;
        say('');
      }else say('The linked recording is unavailable in this dataset.');
    }
  }else if(state.route==='case'){
    const step=Number(params.get('step'));
    state.caseStep=Number.isSafeInteger(step)&&step>=0&&step<(crashCase?.steps.length??0)?step:0;
  }else if(state.route==='jobs'&&params.has('scenario')&&ledger){
    const run=selectRecordedRun(ledger,params);
    const at=run?.job_ledger?.findIndex(job=>String(job.id)===params.get('job'))??-1;
    if(at>=0){
      state.jobScenario=run.scenario;state.jobPolicy=run.policy;state.jobSeed=run.seed;state.detail=run.job_ledger[at].id;
      state.tenant='all';state.query='';state.page=Math.floor(at/15);state.chosen.clear();
      say('');
    }else say('The linked job is unavailable in this dataset.');
  }
  render();
}
function findDefaultRun(rows,value,key) {
  return rows.some(row=>String(row[key])===String(value)) ? value : rows[0]?.[key];
}
function jobRun(){
  const runs=ledger?.trials?.filter(run=>Array.isArray(run.job_ledger))??[];
  const matching=runs.filter(run=>run.scenario===state.jobScenario);
  return matching.find(run=>run.policy===state.jobPolicy&&run.seed===state.jobSeed)??matching[0]??runs[0];
}
function availableJobs(){return jobRun()?.job_ledger??[];}

function render(focusID){
  if(!source)return;
  chart?.dispose();chart=undefined;
  view.replaceChildren();
  view.classList.remove('enter');
  if(!focusID){
    requestAnimationFrame(()=>{view.classList.add('enter');});
  }
  for(const a of document.querySelectorAll('[data-view]')){
    if(a.dataset.view===state.route)a.setAttribute('aria-current','page');else a.removeAttribute('aria-current');
  }
  by('crumb').textContent=names[state.route];
  by('dataset-label').textContent=state.route==='case'?'Bundled recording':datasetName;
  const dead=availableJobs().filter(job=>job.state==='dead').length;
  by('dead-count').textContent=dead?count(dead):'';
  if(state.route==='overview')renderOverview();
  else if(state.route==='jobs'||state.route==='dead')renderJobs(state.route==='dead');
  else if(state.route==='retry')renderRetry();
  else if(state.route==='case')renderCase();
  else renderEvidence();
  if(focusID)by(focusID)?.focus({preventScroll:true});
}
function renderOverview(){
  const top=heading('Recovery overview','Review a recorded run and locate the point where work recovered.');
  const form=add(top,'div',null,'filters');
  const all=source.trials;
  state.scenario=findDefaultRun(all,state.scenario,'scenario');
  const scenarios=all.filter(r=>r.scenario===state.scenario);
  state.policy=findDefaultRun(scenarios,state.policy,'policy');
  const runs=scenarios.filter(r=>r.policy===state.policy);
  state.seed=String(findDefaultRun(runs,state.seed,'seed'));
  const trial=runs.find(r=>String(r.seed)===state.seed);
  const cfg=source.scenarios.find(r=>r.name===trial.scenario);
  choice(form,'overview-scenario','Scenario',unique(all.map(r=>r.scenario)),state.scenario,v=>{state.scenario=v;state.overviewAt=null;});
  choice(form,'overview-policy','Policy',unique(scenarios.map(r=>r.policy)),state.policy,v=>{state.policy=v;state.overviewAt=null;});
  choice(form,'overview-seed','Seed',unique(runs.map(r=>r.seed)).sort(sorting),state.seed,v=>{state.seed=v;state.overviewAt=null;});
  metrics(view,[
    ['Accepted jobs',count(trial.accepted)],['Peak outstanding',count(trial.sampled_peak_outstanding)],
    ['Backlog drain',millis(trial.pre_restore_terminal_drain_ms)],['Dead lettered',count(trial.dead_lettered),trial.dead_lettered>0],
  ]);
  const split=add(view,'div',null,'split');
  const chartBox=add(split,'section',null,'chart',{'aria-label':'Recovery timeline chart'});
  const chartHead=add(chartBox,'header',null,'panel-title');
  add(chartHead,'h2','Recovery timeline');
  add(chartHead,'small',count(trial.samples.length)+' recorded samples');
  const chartTools=add(chartBox,'div',null,'chart-tools');
  const series=add(chartTools,'div',null,'series',{'aria-label':'Displayed series'});
  for(const [key,display] of [['outstanding','Outstanding'],['retries','Delayed retries'],['done','Completed'],['leases','Leases']]){
    const b=button('',()=>{},'',{'data-series':key});b.append(node('i',null,null,{'aria-hidden':'true'}),display);series.append(b);
  }
  chartTools.append(button('Play',()=>{},'chart-button',{'data-play':'','aria-label':'Play or pause timeline'}));
  add(chartBox,'canvas',null,null,{'aria-hidden':'true'});
  const rangeRow=add(chartBox,'div',null,'range-row');
  add(rangeRow,'span','Inspect');
  add(rangeRow,'input',null,null,{type:'range',min:0,value:0,'aria-label':'Inspect timeline sample'});
  const readout=add(chartBox,'div',null,'chart-readout');
  add(readout,'span',null,null,{'data-stamp':''});
  add(readout,'span',null,null,{'data-values':''});
  const [eventsPanel,eventsHead]=panel(split,'Recovery events','run-info');
  add(eventsHead,'small','Run '+trial.seed);
  const timeline=add(eventsPanel,'ol',null,'timeline');
  const eventList=[];
  for(const fault of cfg.receiver_faults??[]){
    eventList.push([fault.from_ms,'Receiver fault begins','fault'],[fault.to_ms,'Receiver restored','ok']);
  }
  for(const event of trial.events??[]){
    const title=event.kind==='worker-killed-after-effect'?'Worker killed after effect':event.kind==='worker-restarted'?'Worker restarted':event.kind.replaceAll('-',' ');
    eventList.push([event.at_ms,title,event.kind.includes('killed')?'fault':'ok']);
  }
  if(!eventList.some(([ms])=>ms===cfg.measure_recovery_from_ms))eventList.push([cfg.measure_recovery_from_ms,'Recovery window begins','']);
  if(trial.pre_restore_terminal_drain_ms!=null)eventList.push([(cfg.measure_recovery_from_ms??0)+trial.pre_restore_terminal_drain_ms,'Backlog terminal','ok']);
  eventList.sort((a,b)=>a[0]-b[0]);
  const eventButtons=eventList.map(([moment,name,kind])=>{
    const li=add(timeline,'li',null,kind);
    const b=button('',()=>chart?.seekMS(moment),'');
    b.append(node('i',null,'pin',{'aria-hidden':'true'}),node('span',name),node('time',textTime(moment)));
    li.append(b);
    return b;
  });
  const runFacts=add(eventsPanel,'dl',null,'quick-facts');
  for(const [name,value] of [['Result',trial.gate_failures?.length?'Gate missed':'Gate passed'],['Workers',cfg.workers],
    ['Delivery p95',millis(trial.delivery_p95_ms)],['Expired leases',count(trial.expired_leases)]]){
    const row=add(runFacts,'div');add(row,'dt',name);add(row,'dd',value);
  }
  const sampleBox=add(eventsPanel,'div',null,'sample-facts');
  add(sampleBox,'h3','Selected sample');
  const sampleValues=add(sampleBox,'dl');
  const slot={};
  for(const [key,display] of [['ready','Ready'],['leased','Leased'],['delayed','Delayed'],['done','Completed']]){
    const pair=add(sampleValues,'div');add(pair,'dt',display);slot[key]=add(pair,'dd');
  }
  chart=createChart(chartBox,{samples:trial.samples,faults:cfg.receiver_faults,restoreMS:cfg.measure_recovery_from_ms??0,onSeek:sample=>{
    const now=sample.at_ms;
    slot.ready.textContent=count((sample.fresh_ready??0)+(sample.separate_retry_ready??0));
    slot.leased.textContent=count(sample.leased);
    slot.delayed.textContent=count(sample.delayed);
    slot.done.textContent=count(sample.completed);
    let active=-1, distance=110;
    eventList.forEach(([time],i)=>{if(Math.abs(time-now)<distance){distance=Math.abs(time-now);active=i;}});
    eventButtons.forEach((b,i)=>{if(i===active)b.setAttribute('aria-current','true');else b.removeAttribute('aria-current');});
  }});
  if(state.overviewAt!=null)chart.seekMS(state.overviewAt);
  const [tenants,tenantsHead]=panel(view,'Tenant outcomes','subpanel');
  if(crashCase)tenantsHead.append(link('Follow one job','#case','button button-small'));
  const exactLedger=ledger?.trials?.some(r=>r.scenario===trial.scenario&&r.policy===trial.policy&&r.seed===trial.seed&&Array.isArray(r.job_ledger));
  tenantsHead.append(button(exactLedger?'Inspect job ledger':'Browse recorded jobs',()=>{
    if(exactLedger){
      state.jobScenario=trial.scenario;state.jobPolicy=trial.policy;state.jobSeed=trial.seed;
    }
    state.detail=null;state.query='';state.tenant='all';state.page=0;setRoute('jobs');
  },'button button-small'));
  table(tenants,['Tenant',['Offered',true],['Completed',true],['Dead letters',true],['Fresh queue p95',true],['Delivery p95',true]],
    (trial.tenants??[]).map(t=>[t.name,count(t.offered),count(t.completed),count(t.dead_lettered),millis(t.fresh_queue_p95_ms),millis(t.delivery_p95_ms)]),'Outcomes by tenant');
  if(trial.gate_failures?.length)add(tenants,'p',trial.gate_failures.join(' · '),'panel-body hint');
}
function renderJobs(deadOnly){
  const run=jobRun();
  const top=heading(deadOnly?'Dead letters':'Job inspector',deadOnly?'Inspect terminal failures and prepare a controlled replay plan.':'Search recorded jobs and trace submission, attempts, and effects.');
  if(!run){
    add(view,'p','This report has no job ledger. Generate a JSON report with --job-ledger and import it here.','empty');return;
  }
  state.jobScenario=run.scenario;state.jobPolicy=run.policy;state.jobSeed=run.seed;
  const form=add(top,'div',null,'filters');
  const choices=unique(ledger.trials.filter(r=>Array.isArray(r.job_ledger)).map(r=>r.scenario));
  choice(form,'job-scenario','Recorded scenario',choices,state.jobScenario,v=>{
    state.jobScenario=v;state.jobPolicy=null;state.jobSeed=null;state.detail=null;state.chosen.clear();state.page=0;state.tenant='all';state.query='';
  });
  const outcomes=run.job_ledger;
  const scoped=deadOnly?outcomes.filter(job=>job.state==='dead'):outcomes;
  const toolbar=add(view,'div',null,'segment-toolbar');
  const search=add(toolbar,'label','Find job','filter',{for:'job-search'});
  const input=add(search,'input',null,null,{id:'job-search',type:'search',placeholder:'Job ID or tenant',value:state.query});
  const tenantOptions=unique(scoped.map(j=>j.tenant));
  if(!tenantOptions.includes(state.tenant))state.tenant='all';
  choice(toolbar,'job-tenant','Tenant',[['all','All tenants'],...tenantOptions],state.tenant,v=>{state.tenant=v;state.page=0;});
  const selection=add(toolbar,'div',null,'more-actions');
  if(deadOnly){
    add(selection,'span',count(state.chosen.size)+' selected');
    selection.append(button('Plan retry',()=>{state.planned=false;setRoute('retry');},'button button-primary',{disabled:state.chosen.size?undefined:''}));
    if(state.chosen.size)selection.lastElementChild.removeAttribute('disabled');
  }
  const grid=add(view,'div',null,'split job-layout');
  const [results,resultsHead]=panel(grid,deadOnly?'Dead-letter queue':'Job ledger');
  const countLabel=add(resultsHead,'small');
  const list=add(results,'div');
  const inspector=add(grid,'section',null,'panel inspector',{tabindex:'-1'});
  function fill(){
    list.replaceChildren();
    const query=state.query.trim().toLowerCase().replace(/^#/,'');
    const filtered=scoped.filter(j=>(state.tenant==='all'||state.tenant===j.tenant)&&
      (!query||jobName(j.id).slice(1).includes(query)||j.tenant.toLowerCase().includes(query)));
    const pages=Math.max(1,Math.ceil(filtered.length/15));
    state.page=Math.min(pages-1,state.page);
    countLabel.textContent=count(filtered.length)+' jobs';
    if(filtered.length===0){add(list,'p','No jobs match these filters.','empty');return;}
    const rows=filtered.slice(state.page*15,(state.page+1)*15).map(job=>{
      const choose=button(jobName(job.id),()=>{
        state.detail=job.id;renderInspector(inspector,job,run);fill();
        if(matchMedia('(max-width:640px)').matches) {
          inspector.focus({preventScroll:true});
          inspector.scrollIntoView({block:'start',behavior:matchMedia('(prefers-reduced-motion: reduce)').matches?'instant':'smooth'});
        } else {
          by('inspect-'+job.id)?.focus({preventScroll:true});
        }
      },'link-button',{id:'inspect-'+job.id,'aria-label':'Inspect job '+jobName(job.id)});
      const row=[choose,job.tenant,statusNode(job.state),count(job.attempts),textTime(job.terminal_ms)];
      if(deadOnly){
        const check=node('input',null,null,{type:'checkbox','aria-label':'Select '+jobName(job.id),id:'select-'+job.id});
        check.checked=state.chosen.has(job.id);
        check.addEventListener('change',()=>{
          if(check.checked)state.chosen.add(job.id);else state.chosen.delete(job.id);
          selection.firstElementChild.textContent=count(state.chosen.size)+' selected';
          selection.lastElementChild.disabled=!state.chosen.size;
        });
        row.unshift(check);
      }
      row.selected=state.detail===job.id;
      return row;
    });
    const cols=['Job ID','Tenant','State',['Attempts',true],['Terminal',true]];
    if(deadOnly)cols.unshift('Select');
    table(list,cols,rows,'Recorded jobs');
    const pager=add(list,'div',null,'pagination');
    const prev=button('Previous',()=>{state.page--;fill();},'button button-small');
    prev.disabled=state.page===0;
    const next=button('Next',()=>{state.page++;fill();},'button button-small');
    next.disabled=state.page+1>=pages;
    pager.append(prev,node('span',(state.page+1)+' of '+pages),next);
  }
  input.addEventListener('input',()=>{state.query=input.value;state.page=0;fill();});
  fill();
  const job=scoped.find(j=>j.id===state.detail)??scoped[0];
  if(job&&state.detail===null){state.detail=job.id;fill();}
  renderInspector(inspector,job,run);
}
function renderInspector(target,job,run){
  target.replaceChildren();
  const top=add(target,'header',null,'panel-title');add(top,'h2',job?'Job '+jobName(job.id):'Job details');
  const body=add(target,'div',null,'panel-body');
  if(!job){add(body,'p','No job in this view.');return;}
  const info=add(body,'dl');
  for(const [name,value] of [['State',status[job.state]??job.state],['Tenant',job.tenant],['Attempts',count(job.attempts)],['Applied effects',count(job.effects)],['Policy',label(run.policy)]]){
    const row=add(info,'div');add(row,'dt',name);add(row,'dd',value);
  }
  add(body,'h3','Recorded milestones');
  const events=add(body,'ol');
  for(const [name,value] of [['Scheduled',job.offered_ms],['Accepted',job.accepted_ms],['First claim',job.first_claim_ms],['Terminal',job.terminal_ms]]){
    if(value!=null)add(events,'li',name+' · +'+count(value)+' ms');
  }
  if(job.attempt_trace?.length){
    add(body,'h3','Attempt history');
    const trace=add(body,'ol',null,'attempt-trace');
    const traceNames={'claimed':'Claimed','retry-scheduled':'Retry scheduled','acknowledged':'Acknowledged','dead-lettered':'Dead lettered','lease-expired':'Lease expired','expired-to-dead-letter':'Lease expired into dead letter'};
    for(const event of job.attempt_trace){
      const entry=add(trace,'li',null,event.kind==='retry-scheduled'?'retry-event':'');
      const desc=add(entry,'div');
      add(desc,'strong',traceNames[event.kind]??event.kind);
      add(desc,'small','Attempt '+count(event.attempt)+(event.due_ms==null?'':' · eligible +'+count(event.due_ms)+' ms'));
      add(entry,'time','+'+count(event.at_ms)+' ms');
    }
  }
  if(job.state==='dead')body.append(button('Plan retry for this job',()=>{
    state.chosen=new Set([job.id]);state.planned=false;setRoute('retry');
  },'button button-primary'));
}
function renderCase(){
  const top=heading('Follow one job','A recorded worker crash between applying an effect and acknowledging delivery.');
  if(!crashCase){
    add(view,'p','The bundled worker-crash trace is unavailable.','empty');
    return;
  }
  const {run,job,steps}=crashCase;
  const actions=add(top,'div',null,'case-actions');
  const fields={scenario:run.scenario,policy:run.policy,seed:run.seed};
  if(datasetName==='Bundled recordings'){
    actions.append(link('Inspect job '+jobName(job.id),workbenchRoute('jobs',{...fields,job:job.id}),'button button-small'));
  }
  actions.append(link('Raw job ledger',reportBase+'benchmarks/jobs-arm64.json','button button-small'));
  metrics(view,[
    ['Job',jobName(job.id)],['Delivery attempts',count(job.attempts)],['Applied effects',count(job.effects)],
    ['Final state',status[job.state]],
  ]);
  const split=add(view,'div',null,'split case-layout');
  const [timeline]=panel(split,'Recorded events');
  const list=add(timeline,'ol',null,'case-events');
  const [frame]=panel(split,'Selected event');
  frame.tabIndex=-1;
  frame.setAttribute('aria-label','Selected event');
  const body=add(frame,'div',null,'panel-body case-frame');
  const title=add(body,'h3');
  const timestamp=add(body,'p',null,'hint');
  const explanation=add(body,'p',null,'case-explanation');
  const announcement=add(body,'span',null,'sr-only',{role:'status'});
  const controls=add(body,'div',null,'case-actions');
  const previous=button('Previous event',()=>show(state.caseStep-1),'button button-small');
  const next=button('Next event',()=>show(state.caseStep+1),'button button-primary button-small');
  controls.append(previous,next);
  const stops=steps.map((step,i)=>{
    const item=add(list,'li');
    const stop=button('',()=>{
      show(i);
      if(matchMedia('(max-width:850px)').matches){
        frame.focus({preventScroll:true});
        frame.scrollIntoView({block:'nearest'});
      }
    },'case-stop');
    add(stop,'time',count(step.at)+' ms');
    add(stop,'span',step.title);
    item.append(stop);
    return stop;
  });
  function show(index,announce=true){
    if(index<0||index>=steps.length)return;
    state.caseStep=index;
    const event=steps[index];
    title.textContent=event.title;
    timestamp.textContent=count(event.at)+' ms after the run started'+
      (event.attempt==null?'.':' · delivery '+count(event.attempt)+'.');
    const context={
      claimed:event.attempt===1?'The first delivery was leased to a worker.':'A later delivery of the same job ID began.',
      'worker-killed-after-effect':'The fault was injected after the effect was recorded and before this delivery could acknowledge the job.',
      'lease-expired':'The queue released the unacknowledged delivery so the same job could be claimed again.',
      acknowledged:'This acknowledgement made the job terminal. The ledger records one applied effect across both deliveries.',
    };
    explanation.textContent=context[event.kind]??'This event came from the job’s recorded attempt history.';
    stops.forEach((stop,i)=>{
      if(i===index)stop.setAttribute('aria-current','step');else stop.removeAttribute('aria-current');
    });
    previous.setAttribute('aria-disabled',String(index===0));
    next.setAttribute('aria-disabled',String(index===steps.length-1));
    if(announce){
      history.replaceState(null,'',workbenchRoute('case',{step:index}));
      announcement.textContent='Event '+(index+1)+' of '+steps.length+'. '+event.title;
    }
  }
  const [outcome]=panel(view,'What the ledger proves','subpanel');
  add(outcome,'p','The crash event establishes that the effect had already been applied. The job ledger records a later delivery and acknowledgment, two attempts in total, and one applied effect.','panel-body');
  show(state.caseStep,false);
}

function renderRetry(){
  heading('Retry lab','Preview retry pacing against recorded dead-letter jobs. This simulation performs no broker writes.');
  const dead=availableJobs().filter(j=>j.state==='dead');
  const selected=dead.filter(j=>state.chosen.has(j.id));
  const included=selected.length?selected:dead.slice(0,12);
  const split=add(view,'div',null,'retry-grid');
  const [config]=panel(split,'Replay plan');
  const form=add(config,'div',null,'panel-body form-grid');
  if(!included.length){
    add(form,'p','No dead letters in this scenario. Select a recorded dead-letter scenario first.','hint');
    form.append(button('Open dead-letter queue',()=>setRoute('dead')));
  }else{
    add(form,'p',count(included.length)+(included.length===1?' job · ':' jobs · ')+(selected.length?'selected in the dead-letter queue':'first recorded dead letters'),'hint');
    numeric(form,'retry-rate','Rate limit, jobs/s',state.retry.rate,1,200,v=>{state.retry.rate=v;});
    numeric(form,'retry-backoff','Initial backoff, ms',state.retry.backoff,10,10000,v=>{state.retry.backoff=v;});
    numeric(form,'retry-attempts','Maximum attempts',state.retry.ceiling,1,10,v=>{state.retry.ceiling=v;});
    choice(form,'retry-dependency','Simulated receiver',[['healthy','Healthy'],['transient','Fails first attempt'],['failed','Continues failing']],
      state.retry.dependency,v=>{state.retry.dependency=v;});
    const preview=button('Preview replay',()=>{state.planned=true;render('preview-retry');},'button button-primary',{id:'preview-retry'});
    form.append(preview,link('Change job selection','#dead','link-button'));
  }
  const [preview]=panel(split,'Predicted schedule');
  if(!state.planned||!included.length){add(preview,'p','Run a preview to inspect dispatch time, repeated attempts, and terminal outcomes.','empty');return;}
  const schedule=simulateRetry(included.map(j=>j.id),state.retry);
  const result=summarizeRetry(schedule);
  const container=add(preview,'div',null,'retry-results');
  metrics(container,[
    ['Dispatches in first second',count(result.firstSecond)],['Jobs completed',count(result.completed)],
    ['Dead lettered',count(result.dead),result.dead>0],['Last dispatch',millis(result.lastDispatch)],
  ]);
  if(state.retry.rate>1){
    const slowerRate=Math.floor(state.retry.rate/2);
    const slower=summarizeRetry(simulateRetry(included.map(j=>j.id),{...state.retry,rate:slowerRate}));
    const compare=add(container,'details',null,'retry-comparison');
    add(compare,'summary','Compare with '+slowerRate+' jobs/s');
    table(compare,['Rate',['First-second dispatches',true],['Last dispatch',true],['Completed',true],['Dead letters',true]],
      [[state.retry.rate,result],[slowerRate,slower]].map(([rate,summary])=>[
        count(rate)+' jobs/s',count(summary.firstSecond),millis(summary.lastDispatch),count(summary.completed),count(summary.dead),
      ]),'Simulated dispatch rate comparison');
    add(compare,'p','Same jobs and receiver behavior. The schedule models dispatch time and assumes immediate outcomes.','hint');
  }
  const horizon=Math.max(1,schedule.at(-1)?.when??0);
  const strip=add(container,'div',null,'retry-strip');
  add(strip,'h3','Dispatch by attempt');
  const markers=add(strip,'div',null,'dispatch-strip',{role:'group','aria-label':'Select an attempt lane'});
  const laneCount=Math.max(...schedule.map(event=>event.attempts));
  let activeAttempt=0, schedulePage=0;
  const slotTable=add(preview,'div');
  function showSchedule(){
    slotTable.replaceChildren();
    const visible=activeAttempt?schedule.filter(event=>event.attempts===activeAttempt):schedule;
    const pageSize=30;
    const pages=Math.max(1,Math.ceil(visible.length/pageSize));
    const page=visible.slice(schedulePage*pageSize,(schedulePage+1)*pageSize);
    table(slotTable,['Job',['Dispatch after',true],['Attempt',true],'Prediction'],page.map(e=>[jobName(e.id),millis(e.when),count(e.attempts),
      e.result==='retry'?'Retry scheduled':statusNode(e.result)]),'Simulated retry schedule');
    if(pages>1){
      const pager=add(slotTable,'div',null,'pagination');
      for(const [name,delta] of [['Previous',-1],['Next',1]]){
        const id='schedule-'+name.toLowerCase();
        const control=button(name,()=>{
          const nextPage=schedulePage+delta;
          if(nextPage<0||nextPage>=pages)return;
          schedulePage=nextPage;showSchedule();by(id)?.focus({preventScroll:true});
        },'button button-small',{id,'aria-disabled':String(schedulePage+delta<0||schedulePage+delta>=pages)});
        pager.append(control);
        if(delta<0)add(pager,'span',(schedulePage+1)+' of '+pages);
      }
    }
  }
  Array.from({length:laneCount},(_,i)=>i+1).forEach(attempt=>{
    const lane=button('',()=>{
      activeAttempt=activeAttempt===attempt?0:attempt;schedulePage=0;
      for(const b of markers.querySelectorAll('button'))b.setAttribute('aria-pressed',String(Number(b.dataset.attempt)===activeAttempt));
      showSchedule();
    },'dispatch-lane',{'data-attempt':attempt,'aria-label':'Filter schedule to attempt '+attempt,'aria-pressed':'false'});
    add(lane,'span','Attempt '+attempt);
    const rail=add(lane,'i',null,null,{'aria-hidden':'true'});
    const events=schedule.filter(e=>e.attempts===attempt);
    const groupSize=Math.max(1,Math.ceil(events.length/64));
    for(let i=0;i<events.length;i+=groupSize){
      const event=events[i],dot=add(rail,'b',null,event.result);
      dot.style.left=(event.when/horizon*100)+'%';
    }
    add(lane,'strong',count(events.length));
    markers.append(lane);
  });
  const axis=add(strip,'div',null,'dispatch-axis');
  add(axis,'span','0 ms');add(axis,'span',millis(horizon));
  showSchedule();
}
function bars(parent,rows,title,unit,maxOverride){
  const [box]=panel(parent,title);
  const list=add(box,'div',null,'panel-body');
  const max=maxOverride??Math.max(1,...rows.map(x=>x[1]));
  for(const [name,value,bad] of rows){
    const row=add(list,'div',null,'bar-row');
    add(row,'span',name);
    const track=add(row,'div',null,'bar-track',{'aria-hidden':'true'});
    const bar=add(track,'div',null,'bar'+(bad?' bad':''));
    bar.style.setProperty('--width',Math.min(100,value/max*100)+'%');
    add(row,'strong',unit==='ms'?millis(value):count(value));
  }
  return box;
}
function rowsForEvidence(kind){
  if(kind==='engines'){
    return engines.trials.filter(row=>
      state.probe==='handoff'?row.probe.startsWith('stale-ack'):
      state.probe==='crash'?row.probe==='worker-kill-after-effect':
      row.probe===state.condition&&row.offered_per_second===state.rate);
  }
  return (kind==='external'?external:failover).trials;
}
function renderEvidence(){
  heading('Benchmark evidence','Inspect the published experiments and their raw records.');
  const toolbar=add(view,'div',null,'evidence-toolbar');
  const controls=add(toolbar,'div',null,'filters');
  choice(controls,'evidence-kind','Experiment',[['engines','Broker contracts'],['external','External Postgres worker'],['failover','JetStream failover']],
    state.evidence,v=>{state.evidence=v;state.evidenceRound='all';});
  const report={engines,external,failover}[state.evidence];
  if(!report){
    add(view,'p','This evidence file could not be loaded. The published reports are still available.','empty');
    toolbar.append(link('Published reports',reportBase+'benchmarks'));
    return;
  }
  if(state.evidence==='engines'){
    choice(controls,'evidence-probe','Probe',[['handoff','Stale acknowledgment'],['crash','Worker kill'],['load','Load and blackout']],
      state.probe,v=>{state.probe=v;state.evidenceRound='all';});
    if(state.probe==='load'){
      choice(controls,'evidence-rate','Offered jobs/s',engines.plan.offered_rates,state.rate,v=>state.rate=Number(v));
      choice(controls,'evidence-condition','Receiver',[['steady-load','Healthy'],['dependency-blackout','Blackout']],state.condition,v=>state.condition=v);
    }
  }
  const allRows=rowsForEvidence(state.evidence);
  const rounds=unique(allRows.map(r=>r.round)).sort(sorting);
  if(state.evidenceRound!=='all'&&!rounds.includes(Number(state.evidenceRound)))state.evidenceRound='all';
  choice(controls,'evidence-round','Round',[['all','All rounds'],...rounds],state.evidenceRound,v=>state.evidenceRound=v);
  toolbar.append(link('Raw evidence ↗','./data/'+dataPaths[state.evidence]));
  const rows=allRows.filter(r=>state.evidenceRound==='all'||String(r.round)===state.evidenceRound);
  if(state.evidence==='engines')renderEngines(rows);
  else if(state.evidence==='external')renderExternal(rows);
  else renderFailover(rows);
  const guide={engines:'ENGINES',external:'EXTERNAL',failover:'FAILOVER'}[state.evidence];
  const note=add(view,'p','Recorded local experiments. ','footnote');
  note.append(link('Methodology and limitations ↗',reportBase+'benchmarks/'+guide+'.md','link-button'));
}
function renderEngines(rows){
  const kind=state.probe;
  metrics(view,[['Trials',count(rows.length)],['Accepted',count(sum(rows,'accepted'))],['Applied effects',count(sum(rows,'effects_applied'))],
    ['Without effect',count(sum(rows,'accepted_without_effect')),sum(rows,'accepted_without_effect')>0]]);
  const split=add(view,'div',null,'evidence-content');
  const adapters=unique(rows.map(r=>r.engine));
  const figure=adapters.map(name=>{
    const group=rows.filter(r=>r.engine===name);
    const value=kind==='handoff'?group.filter(r=>r.stale_ack_allowed).length:
      median(group.map(r=>(kind==='crash'?r.kill_to_redelivery_us:r.scheduled_to_ack_p95_us)/1000));
    return [label(name),value??0,kind==='handoff'&&value>0];
  });
  bars(split,figure,kind==='handoff'?'Stale acknowledgments accepted':kind==='crash'?'Median kill-to-redelivery':'Median delivery p95',
    kind==='handoff'?'count':'ms',kind==='handoff'?Math.max(1,...adapters.map(e=>rows.filter(r=>r.engine===e).length)):undefined);
  const [readout]=panel(split,kind==='handoff'?'How to read this probe':'Reconciliation');
  const explainer=add(readout,'div',null,'panel-body');
  add(explainer,'p',kind==='handoff'
    ?'The old worker intentionally acknowledges before any effect, after the delivery has already moved. Guarded Streams checks the delivery generation before it can settle.'
    :kind==='crash'?'The process dies after committing an independent effect. The surviving delivery must reconcile to the same ID and leave one applied effect.'
    :'Every accepted job must reach the effect ledger and a confirmed acknowledgment. Timing includes the configured transport and adapter.','hint');
  const [detail]=panel(view,'Recorded trials','subpanel');
  table(detail,['Engine',['Round',true],'Probe',['Accepted',true],['Effects',true],['Missing',true],'Stale acknowledgment'],
    rows.map(r=>[label(r.engine),r.round,r.probe.replaceAll('-',' '),r.accepted,r.effects_applied,r.accepted_without_effect,
      r.stale_ack_allowed==null?'—':r.stale_ack_allowed?'Accepted':'Rejected']),'Recorded engine trials');
}
function renderExternal(rows){
  const safe=rows.filter(r=>r.mode==='safe'),control=rows.filter(r=>r.mode==='ack-first');
  const effectCount=group=>group.reduce((n,r)=>n+r.final.effect_ids.length,0);
  metrics(view,[['Worker kills',count(rows.length)],['Safe effects',count(effectCount(safe))],
    ['Control without effect',count(sum(control,'accepted_without_effect')),true],
    ['Safe recovery median',millis(median(safe.map(r=>r.kill_to_replacement_outcome_ms)))]]);
  const split=add(view,'div',null,'evidence-content');
  bars(split,[['Commit first',effectCount(safe),false],['Acknowledge first',effectCount(control),false]],'Effects committed in Postgres','count');
  const [info]=panel(split,'Crash boundary');
  add(info,'p','The worker is paused after its first operation. The runner inspects Redis and Postgres independently, then sends SIGKILL and starts another worker.','panel-body hint');
  const [detail]=panel(view,'Recorded trials','subpanel');
  table(detail,['Worker',['Round',true],['Effects before kill',true],['Attempts afterwards',true],['Effects afterwards',true],['Missing',true]],
    rows.map(r=>[label(r.mode),r.round,r.checkpoint.effect_ids.length,r.final.delivery_attempts.length,r.final.effect_ids.length,r.accepted_without_effect]),'Postgres worker trials');
}
function renderFailover(rows){
  const length=(rs,key)=>rs.reduce((n,row)=>n+row[key].length,0);
  metrics(view,[['Leader kills',count(rows.length)],['Confirmed publishes',count(length(rows,'confirmed_publish_ids'))],
    ['Unconfirmed publishes',count(length(rows,'publish_ids_without_confirmation'))],
    ['Missing confirmed',count(length(rows,'confirmed_ids_without_effect'))]]);
  const split=add(view,'div',null,'evidence-content');
  bars(split,rows.map(r=>['Round '+r.round,r.kill_to_observed_leader_ms,false]),'Time to observe new leader','ms');
  const [info]=panel(split,'Publication outcomes');
  const facts=add(info,'dl',null,'quick-facts');
  for(const [name,value] of [
    ['Confirmed before kill',sum(rows,'confirmed_before_kill')],['Confirmed during failover',sum(rows,'confirmed_during_failover')],
    ['Confirmed after election',sum(rows,'confirmed_after_leader_elected')],['Unconfirmed with effect',length(rows,'unconfirmed_ids_with_effect')],
    ['Abandoned delivery replayed',rows.filter(r=>r.abandoned_delivery_replayed).length],
  ]){
    const r=add(facts,'div');add(r,'dt',name);add(r,'dd',count(value));
  }
  add(info,'p','Unconfirmed means the publisher did not receive a receipt. The effect ledger is checked separately.','panel-body hint');
  const [detail]=panel(view,'Recorded trials','subpanel');
  table(detail,['Round','Killed leader','New leader',['Election observed',true],['Confirmed',true],['Unconfirmed',true],['Missing confirmed',true]],
    rows.map(r=>[r.round,r.killed_stream_leader,r.new_stream_leader,millis(r.kill_to_observed_leader_ms),
      r.confirmed_publish_ids.length,r.publish_ids_without_confirmation.length,r.confirmed_ids_without_effect.length]),'Cluster failover trials');
}
window.addEventListener('hashchange',()=>{
  restoreRoute();
  by('workspace').focus({preventScroll:true});
  window.scrollTo({top:0,behavior:'instant'});
});
let importRevision=0;
by('import-button').addEventListener('click',()=>by('import-file').click());
by('import-file').addEventListener('change',async e=>{
  const file=e.target.files[0];
  e.target.value='';
  if(!file)return;
  const revision=++importRevision;
  try{
    if(file.size>32*1024*1024)throw new Error('Choose a report smaller than 32 MB.');
    const report=validateReport(JSON.parse(await file.text()));
    if(revision!==importRevision)return;
    source=report;ledger=report;datasetName=file.name;state.overviewAt=null;
    state.detail=null;state.jobPolicy=null;state.jobSeed=null;state.chosen.clear();state.query='';state.tenant='all';state.page=0;state.planned=false;
    say('Imported locally. No report was uploaded.');
    render('import-button');
  }catch(error){if(revision===importRevision)say(error.message);}
});
try{
  const optional=async(kind,parse=report=>report)=>{
    try{return parse(await fetchJSON(dataPaths[kind]));}catch{return undefined;}
  };
  const [recordings,jobLedger,engineRuns,externalRuns,failoverRuns]=await Promise.all([
    fetchJSON(dataPaths.runtime).then(validateReport),optional('jobs',validateReport),
    optional('engines'),optional('external'),optional('failover'),
  ]);
  if(!source){
    [source,ledger,engines,external,failover]=[recordings,jobLedger,engineRuns,externalRuns,failoverRuns];
    crashCase=ledger&&buildCrashCase(ledger);
    restoreRoute();
  }else{
    [engines,external,failover]=[engineRuns,externalRuns,failoverRuns];
    crashCase=jobLedger&&buildCrashCase(jobLedger);
    render();
  }
}catch(error){
  if(!source){
    view.replaceChildren(node('p',error.message,'loading',{role:'alert'}));
    view.append(button('Reload recordings',()=>location.reload()));
  }
}

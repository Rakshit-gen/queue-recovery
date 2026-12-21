import {createNumberTicker} from './vendor/beui-number-ticker.js';
import {revealAt} from './vendor/evilcharts-hover-reveal.js';

const workbenchRoutes=new Set(['#overview','#jobs','#dead','#retry','#evidence']);
function redirectLegacyRoute(){
  if(workbenchRoutes.has(location.hash)){
    location.replace(new URL('./workbench.html'+location.hash,location.href));
    return true;
  }
  return false;
}
window.addEventListener('hashchange',redirectLegacyRoute);
if(!redirectLegacyRoute()){
  initializeCopy();
  initializeTrace().catch(()=>{
    const sample=document.getElementById('trace-sample');
    sample.textContent='Preview unavailable';
    document.getElementById('trace-time').disabled=true;
    for(const button of document.querySelectorAll('[data-policy]'))button.disabled=true;
  });
}

function initializeCopy(){
  const copy=document.getElementById('copy');
  copy.addEventListener('click',async()=>{
    const command=document.getElementById('command');
    const feedback=document.getElementById('copy-feedback');
    try{
      await navigator.clipboard.writeText(command.textContent.trim());
      feedback.textContent='Commands copied.';
    }catch{
      const range=document.createRange();
      range.selectNodeContents(command);
      const selection=window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      feedback.textContent='Commands selected. Press your copy shortcut.';
    }
  });
}

async function initializeTrace(){
  const response=await fetch('./data/suite-arm64.json');
  if(!response.ok)throw new Error('Report unavailable');
  const report=await response.json();
  const scenario=report.scenarios.find(s=>s.name==='noisy-tenant');
  const runs=report.trials.filter(r=>r.scenario==='noisy-tenant'&&r.seed===42&&['fair','fixed'].includes(r.policy));
  if(!scenario||runs.length!==2)throw new Error('Preview runs unavailable');
  const runByPolicy=new Map(runs.map(r=>[r.policy,r]));
  const end=Math.max(...runs.map(r=>r.samples.at(-1).at_ms));
  const peak=Math.max(...runs.map(r=>r.sampled_peak_outstanding));
  const step=Math.ceil(peak/4/50)*50;
  const scale=step*4;
  const container=document.querySelector('.trace');
  const canvas=container.querySelector('canvas');
  const ctx=canvas.getContext('2d');
  const slider=document.getElementById('trace-time');
  const output=document.getElementById('trace-sample');
  const updateQuiet=createNumberTicker(document.getElementById('quiet-wait'));
  const updatePeak=createNumberTicker(document.getElementById('peak'));
  let samples=[],index=0,chartWidth=0,chartHeight=0;
  const box=()=>({left:39,top:11,width:Math.max(10,chartWidth-53),height:Math.max(10,chartHeight-35)});
  const outstanding=p=>p.accepted-p.completed-p.dead_lettered;
  function draw(){
    if(!ctx||!chartWidth||!samples.length)return;
    const dpr=Math.min(2,window.devicePixelRatio||1);
    ctx.setTransform(dpr,0,0,dpr,0,0);
    ctx.clearRect(0,0,chartWidth,chartHeight);
    const {left,top,width,height}=box();
    const x=ms=>left+width*ms/end;
    const y=value=>top+height*(1-value/scale);
    for(const fault of scenario.receiver_faults??[]){
      ctx.fillStyle='#a557434d';
      ctx.fillRect(x(fault.from_ms),top,x(fault.to_ms)-x(fault.from_ms),height);
    }
    ctx.font='10px ui-monospace, monospace';ctx.fillStyle='#c0cbb9';ctx.textAlign='right';ctx.textBaseline='middle';
    for(let i=0;i<=4;i++){
      const at=y(i*step);
      ctx.strokeStyle='#475447';ctx.lineWidth=1;
      ctx.beginPath();ctx.moveTo(left,at);ctx.lineTo(left+width,at);ctx.stroke();
      ctx.fillText(String(i*step),left-5,at);
    }
    ctx.textAlign='center';
    for(let i=0;i<=4;i++){
      ctx.fillText((end*i/4000).toFixed(1)+'s',x(end*i/4),top+height+14);
    }
    function trace(points,color){
      let prev=null;
      ctx.strokeStyle=color;ctx.lineWidth=1.7;ctx.beginPath();
      for(const point of points){
        if(point===null){prev=null;continue;}
        const xpos=x(point.at_ms),ypos=y(outstanding(point));
        if(prev===null)ctx.moveTo(xpos,ypos);
        else {ctx.lineTo(xpos,y(outstanding(prev)));ctx.lineTo(xpos,ypos);}
        prev=point;
      }
      ctx.stroke();
    }
    const [before,after]=revealAt(samples,index);
    trace(after,'#76876d');
    trace(before,'#d0e59f');
    const active=samples[index], mark=x(active.at_ms);
    ctx.setLineDash([3,4]);ctx.strokeStyle='#e9eddb';ctx.lineWidth=1;
    ctx.beginPath();ctx.moveTo(mark,top);ctx.lineTo(mark,top+height);ctx.stroke();ctx.setLineDash([]);
    ctx.fillStyle='#d0e59f';ctx.beginPath();ctx.arc(mark,y(outstanding(active)),3.2,0,Math.PI*2);ctx.fill();
  }
  function closest(ms){
    let best=0;
    for(let i=1;i<samples.length;i++)if(Math.abs(samples[i].at_ms-ms)<Math.abs(samples[best].at_ms-ms))best=i;
    return best;
  }
  function show(next){
    index=Math.min(samples.length-1,Math.max(0,next));
    const selected=samples[index];
    if(!selected)return;
    slider.value=String(index);
    const time=(selected.at_ms/1000).toFixed(2)+' s';
    const jobs=outstanding(selected);
    slider.setAttribute('aria-valuetext',time+', '+jobs+' outstanding jobs');
    output.textContent=time+' · '+jobs;
    draw();
  }
  function select(policy){
    for(const control of container.querySelectorAll('[data-policy]')){
      control.setAttribute('aria-pressed',String(control.dataset.policy===policy));
    }
    const run=runByPolicy.get(policy);
    const prior=samples[index]?.at_ms??scenario.measure_recovery_from_ms;
    samples=run.samples;
    slider.max=String(samples.length-1);
    updateQuiet(run.tenants.find(t=>t.name==='quiet').fresh_queue_p95_ms);
    updatePeak(run.sampled_peak_outstanding);
    show(closest(prior));
  }
  for(const control of container.querySelectorAll('[data-policy]')){
    control.addEventListener('click',()=>select(control.dataset.policy));
  }
  slider.addEventListener('input',()=>show(Number(slider.value)));
  function seekPointer(event){
    const rect=canvas.getBoundingClientRect();
    const {left,width}=box();
    const next=closest((event.clientX-rect.left-left)*end/width);
    if(next!==index)show(next);
  }
  canvas.addEventListener('pointermove',event=>{if(event.pointerType!=='touch')seekPointer(event);});
  canvas.addEventListener('click',seekPointer);
  new ResizeObserver(()=>{
    const bounds=canvas.getBoundingClientRect();
    chartWidth=bounds.width;chartHeight=bounds.height;
    const dpr=Math.min(2,window.devicePixelRatio||1);
    canvas.width=Math.round(chartWidth*dpr);
    canvas.height=Math.round(chartHeight*dpr);
    draw();
  }).observe(canvas);
  select('fair');
}

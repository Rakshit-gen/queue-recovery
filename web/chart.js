const tones = {
  outstanding: ['Outstanding','#d1e39d', s => s.accepted-s.completed-s.dead_lettered],
  done: ['Completed','#91c4ab', s => s.completed],
  retries: ['Delayed retries','#efa188', s => s.delayed],
  leases: ['Leases','#9dbbd1', s => s.leased],
};
const seconds = ms => (ms/1000).toFixed(ms < 10000 ? 2 : 1)+' s';
const number = new Intl.NumberFormat('en');

export function createChart(root, {samples, faults, restoreMS, onSeek}) {
  const points = samples?.length ? samples : [{at_ms:0,accepted:0,completed:0,dead_lettered:0,delayed:0,leased:0}];
  const canvas = root.querySelector('canvas');
  const ctx = canvas.getContext('2d');
  const slider = root.querySelector('input');
  const play = root.querySelector('[data-play]');
  const stamp = root.querySelector('[data-stamp]');
  const values = root.querySelector('[data-values]');
  const active = new Set(['outstanding','retries']);
  const lastMS = Math.max(points.at(-1).at_ms,restoreMS,1000);
  let width = 0, height = 0, selected = points.length-1, frame = 0, playFrom = 0, playMS = 0;
  let playing = false;
  slider.max=String(points.length-1);
  function dimensions() {return {x:38,y:15,w:Math.max(20,width-53),h:Math.max(20,height-39)};}
  const pick = ms => {
    let lower=0,upper=points.length-1;
    while(lower<upper){
      const mid=Math.floor((lower+upper)/2);
      if(points[mid].at_ms<ms)lower=mid+1;else upper=mid;
    }
    if(lower>0&&ms-points[lower-1].at_ms<points[lower].at_ms-ms)return lower-1;
    return lower;
  };
  function draw(){
    if(!ctx||!width||!height)return;
    const dpr=Math.min(2,devicePixelRatio||1);
    ctx.setTransform(dpr,0,0,dpr,0,0);
    ctx.clearRect(0,0,width,height);
    const {x,y,w,h}=dimensions();
    const mx=Math.max(4,...[...active].flatMap(key=>points.map(tones[key][2])));
    const rough=mx/4,power=10**Math.floor(Math.log10(rough));
    const step=([1,2,2.5,5,10].find(value=>value>=rough/power)||10)*power;
    const max=step*4;
    const px=ms=>x+w*ms/lastMS;
    const py=value=>y+h*(1-value/max);
    for(const fault of faults??[]){
      ctx.fillStyle='#a95a4440';
      ctx.fillRect(px(fault.from_ms),y,px(fault.to_ms)-px(fault.from_ms),h);
    }
    ctx.font='11px ui-monospace, monospace';
    ctx.textAlign='right';ctx.textBaseline='middle';ctx.lineWidth=1;
    for(let i=0;i<=4;i++){
      const val=i*step, y0=py(val);
      ctx.strokeStyle='#465145';ctx.beginPath();ctx.moveTo(x,y0);ctx.lineTo(x+w,y0);ctx.stroke();
      ctx.fillStyle='#c0cbb6';ctx.fillText(String(val),x-6,y0);
    }
    ctx.textAlign='center';
    for(let i=0;i<=4;i++){
      ctx.fillStyle='#bac5b0';
      ctx.fillText((i*lastMS/4000).toFixed(1)+'s',x+i*w/4,y+h+16);
    }
    ctx.setLineDash([4,4]);ctx.strokeStyle='#a5b495';
    ctx.beginPath();ctx.moveTo(px(restoreMS),y);ctx.lineTo(px(restoreMS),y+h);ctx.stroke();ctx.setLineDash([]);
    const point=points[selected];
    const inspectX=px(point.at_ms);
    for(const key of active){
      const [,color,value]=tones[key];ctx.strokeStyle=color;ctx.lineWidth=1.7;
      ctx.beginPath();
      for(const [i,p] of points.entries()){
        const x0=px(p.at_ms),y0=py(value(p));
        if(i===0)ctx.moveTo(x0,y0);else{ctx.lineTo(x0,py(value(points[i-1])));ctx.lineTo(x0,y0);}
      }
      ctx.stroke();
    }
    ctx.strokeStyle='#f7f5e1';ctx.lineWidth=1;ctx.beginPath();ctx.moveTo(inspectX,y);ctx.lineTo(inspectX,y+h);ctx.stroke();
    for(const key of active){
      const [,color,value]=tones[key];ctx.fillStyle=color;ctx.beginPath();ctx.arc(inspectX,py(value(point)),3.4,0,Math.PI*2);ctx.fill();
    }
  }
  function seek(index){
    selected=Math.min(points.length-1,Math.max(0,index));
    const point=points[selected];
    slider.value=String(selected);
    slider.setAttribute('aria-valuetext',seconds(point.at_ms));
    stamp.textContent='At '+seconds(point.at_ms);
    values.textContent=[...active].map(key=>tones[key][0]+' '+number.format(tones[key][2](point))).join(' · ');
    draw();
    onSeek?.(point);
  }
  function pause(){playing=false;play.textContent='Play';cancelAnimationFrame(frame);}
  function tick(now){
    if(!playing)return;
    const goal=playMS+now-playFrom;
    const i=pick(goal);
    if(i!==selected)seek(i);
    if(goal>=points.at(-1).at_ms){pause();return;}
    frame=requestAnimationFrame(tick);
  }
  function resize(){
    const size=canvas.getBoundingClientRect();
    width=size.width;height=size.height;
    const dpr=Math.min(2,devicePixelRatio||1);
    canvas.width=Math.round(width*dpr);
    canvas.height=Math.round(height*dpr);
    draw();
  }
  play.addEventListener('click',()=>{
    if(playing){pause();return;}
    if(selected===points.length-1)seek(0);
    if(points.length<2)return;
    playing=true;play.textContent='Pause';
    playFrom=performance.now();playMS=points[selected].at_ms;
    frame=requestAnimationFrame(tick);
  });
  slider.addEventListener('input',()=>{pause();seek(Number(slider.value));});
  canvas.addEventListener('pointermove',event=>{
    if(event.pointerType==='touch'||playing)return;
    const rect=canvas.getBoundingClientRect(), d=dimensions();
    const index=pick((event.clientX-rect.left-d.x)*lastMS/d.w);
    if(index!==selected)seek(index);
  });
  canvas.addEventListener('click',event=>{
    pause();
    const rect=canvas.getBoundingClientRect(), d=dimensions();
    seek(pick((event.clientX-rect.left-d.x)*lastMS/d.w));
  });
  for(const button of root.querySelectorAll('[data-series]')){
    const key=button.dataset.series;
    button.style.setProperty('--tone',tones[key][1]);
    button.setAttribute('aria-pressed',String(active.has(key)));
    button.addEventListener('click',()=>{
      if(active.has(key)&&active.size>1)active.delete(key);else active.add(key);
      button.setAttribute('aria-pressed',String(active.has(key)));
      seek(selected);
    });
  }
  function pauseWhenHidden(){if(document.hidden&&playing)pause();}
  document.addEventListener('visibilitychange',pauseWhenHidden);
  const visibility=new IntersectionObserver(([entry])=>{if(!entry.isIntersecting&&playing)pause();});
  visibility.observe(canvas);
  const observer=new ResizeObserver(resize);
  observer.observe(canvas);
  seek(selected);
  return {
    seekMS(ms){pause();seek(pick(ms));},
    dispose(){
      pause();observer.disconnect();visibility.disconnect();
      document.removeEventListener('visibilitychange',pauseWhenHidden);
    },
  };
}

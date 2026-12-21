import {pairedQuietWait, workbenchRoute} from './model.js';
import {createNumberTicker} from './vendor/beui-number-ticker.js';
import {revealAt} from './vendor/evilcharts-hover-reveal.js';

const workbenchRoutes = new Set(['#overview', '#jobs', '#dead', '#retry', '#evidence']);
function redirectLegacyRoute() {
  if (!workbenchRoutes.has(location.hash.split('?')[0])) return false;
  location.replace(new URL('./workbench.html' + location.hash, location.href));
  return true;
}
window.addEventListener('hashchange', redirectLegacyRoute);
if (!redirectLegacyRoute()) {
  initializeCopy();
  initializeTrace().catch(() => {
    document.getElementById('trace-sample').textContent = 'Replay unavailable';
  });
}

function initializeCopy() {
  const copy = document.getElementById('copy');
  copy.disabled = false;
  copy.addEventListener('click', async () => {
    const command = document.getElementById('command');
    const feedback = document.getElementById('copy-feedback');
    try {
      await navigator.clipboard.writeText(command.textContent.trim());
      feedback.textContent = 'Commands copied.';
    } catch {
      const range = document.createRange();
      range.selectNodeContents(command);
      const selection = window.getSelection();
      selection.removeAllRanges();
      selection.addRange(range);
      feedback.textContent = 'Commands selected. Press your copy shortcut.';
    }
  });
}

const BAYER = [
  [0,  8,  2, 10],
  [12, 4, 14,  6],
  [3, 11,  1,  9],
  [15, 7, 13,  5],
];
const outstanding = sample => sample.accepted - sample.completed - sample.dead_lettered;
const formatCount = new Intl.NumberFormat('en');
const formatTime = ms => (ms / 1000).toFixed(2) + ' s';

async function initializeTrace() {
  const response = await fetch('./data/suite-arm64.json');
  if (!response.ok) throw new Error('Report unavailable');
  const report = await response.json();
  renderSeedEvidence(report);
  const scenario = report.scenarios.find(s => s.name === 'noisy-tenant');
  const runs = report.trials.filter(r => r.scenario === 'noisy-tenant' && r.seed === 42 && ['fair', 'fixed'].includes(r.policy));
  if (!scenario || runs.length !== 2) throw new Error('Preview runs unavailable');
  const runByPolicy = new Map(runs.map(run => [run.policy, run]));
  const end = Math.max(...runs.map(run => run.samples.at(-1).at_ms));
  const peak = Math.max(...runs.map(run => run.sampled_peak_outstanding));
  const step = Math.ceil(peak / 4 / 50) * 50;
  const scale = step * 4;

  const container = document.querySelector('.trace');
  const canvas = container.querySelector('canvas');
  const ctx = canvas.getContext('2d');
  const field = document.createElement('canvas');
  const fieldCtx = field.getContext('2d');
  const slider = document.getElementById('trace-time');
  const phase = document.getElementById('trace-phase');
  const share = document.getElementById('share-replay');
  const workbench = document.getElementById('open-frame');
  const frameURL = document.getElementById('frame-url');
  const shareFeedback = document.getElementById('share-feedback');
  const output = document.getElementById('trace-sample');
  const play = document.getElementById('trace-play');
  const speed = document.getElementById('trace-speed');
  const back = document.getElementById('trace-back');
  const nextSample = document.getElementById('trace-next');
  const compare = document.getElementById('trace-compare');
  const comparison = document.getElementById('frame-comparison');
  const comparisonTime = document.getElementById('compare-time');
  const contrast = document.getElementById('trace-alternate');
  const comparisonCounts = new Map(['fair', 'fixed'].map(policy => [
    policy, document.getElementById('compare-' + policy),
  ]));
  const heroPlay = document.getElementById('hero-play');
  const chapters = [...container.querySelectorAll('[data-chapter]')];
  const policies = [...container.querySelectorAll('[data-policy]')];
  const faults = scenario.receiver_faults;
  const moments = [0, faults[0].from_ms, scenario.measure_recovery_from_ms];
  const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
  const updateCompleted = createNumberTicker(document.getElementById('completed'));
  const updatePeak = createNumberTicker(document.getElementById('peak'));
  let samples = [], index = 0, width = 0, height = 0, dpr = 1;
  const quietWait = run => run.tenants.find(tenant => tenant.name === 'quiet').fresh_queue_p95_ms;
  const longestWait = Math.max(...runs.map(quietWait), 1);
  const query = new URLSearchParams(location.search);
  const sharedTime = query.has('at') ? Number(query.get('at')) : NaN;
  let activePolicy = 'fair', positioned = false;
  let playing = false, frame = 0, startTime = 0, startSample = 0, rate = Number(speed.value);
  let comparing = query.get('compare') === '1';
  const x = ms => 41 + (width - 60) * ms / end;
  const y = jobs => 10 + (height - 34) * (1 - jobs / scale);
  const inFault = ms => faults.some(fault => ms >= fault.from_ms && ms < fault.to_ms);

  const otherPolicy = () => activePolicy === 'fair' ? 'fixed' : 'fair';
  const timeAt = now => startSample + (now - startTime) * rate;

  function paintLine(points, color) {
    ctx.strokeStyle = color;
    ctx.beginPath();
    let previous = null;
    for (const point of points) {
      if (!point) continue;
      const at = x(point.at_ms);
      const value = y(outstanding(point));
      if (previous) {
        ctx.lineTo(at, y(outstanding(previous)));
        ctx.lineTo(at, value);
      } else {
        ctx.moveTo(at, value);
      }
      previous = point;
    }
    ctx.stroke();
  }

  // Rasterize once per policy and size. Playback reveals the recorded field
  // up to the cursor. The amount of texture above the baseline follows backlog.
  function rasterize() {
    if (!fieldCtx || width <= 60 || !samples.length) return;
    const cell = 3;
    field.width = Math.ceil((x(end) - x(0)) / cell);
    field.height = Math.ceil((y(0) - y(scale)) / cell);
    let sample = 0;
    for (let column = 0; column < field.width; column++) {
      const ms = (column + .5) / field.width * end;
      while (sample + 1 < samples.length && samples[sample + 1].at_ms <= ms) sample++;
      const jobs = outstanding(samples[sample]);
      const surface = field.height * (1 - jobs / scale);
      const fault = inFault(ms);
      for (let row = 0; row < field.height; row++) {
        const depth = (row - surface) / Math.max(1, field.height - surface);
        const threshold = (BAYER[row % 4][column % 4] + .5) / 16;
        if (depth >= 0 && ms <= samples.at(-1).at_ms) {
          const contour = .20 * Math.cos(depth * 22 + column * .10);
          if (threshold < .85 - .53 * depth + contour) {
            fieldCtx.fillStyle = fault ? '#eca86d' : '#bdd698';
            fieldCtx.fillRect(column, row, 1, 1);
          }
        } else if (fault && threshold < .12) {
          fieldCtx.fillStyle = '#eca86d';
          fieldCtx.fillRect(column, row, 1, 1);
        }
      }
    }
  }

  function draw() {
    if (!ctx || width <= 60 || !samples.length) return;
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);
    const mark = x(samples[index].at_ms);
    const left = x(0), top = y(scale), right = x(end), bottom = y(0);
    ctx.lineWidth = 1;
    ctx.font = '10px ui-monospace, monospace';
    ctx.textBaseline = 'middle';
    ctx.textAlign = 'right';
    ctx.fillStyle = '#b3c3b5';
    for (let jobs = 0; jobs <= scale; jobs += step) {
      const at = y(jobs);
      ctx.strokeStyle = '#41574b';
      ctx.beginPath();
      ctx.moveTo(left, at);
      ctx.lineTo(right, at);
      ctx.stroke();
      ctx.fillText(formatCount.format(jobs), left - 6, at);
    }
    ctx.textAlign = 'center';
    for (let i = 0; i <= 3; i++) {
      const seconds = i * 2;
      ctx.fillText(seconds + 's', x(seconds * 1000), bottom + 15);
    }
    if (field.width && field.height && fieldCtx) {
      ctx.imageSmoothingEnabled = false;
      ctx.globalAlpha = .23;
      ctx.drawImage(field, left, top, right - left, bottom - top);
      ctx.save();
      ctx.beginPath();
      ctx.rect(left, top, mark - left, bottom - top);
      ctx.clip();
      ctx.globalAlpha = .94;
      ctx.drawImage(field, left, top, right - left, bottom - top);
      ctx.restore();
      ctx.globalAlpha = 1;
    }
    const [before, after] = revealAt(samples, index);
    paintLine(after, '#849680');
    paintLine(before, '#e2ebcc');
    if (comparing) {
      ctx.setLineDash([4, 3]);
      ctx.lineWidth = 1.5;
      paintLine(runByPolicy.get(otherPolicy()).samples, '#a6d6e6');
      ctx.lineWidth = 1;
    }
    ctx.strokeStyle = inFault(samples[index].at_ms) ? '#f3b477' : '#dce9ca';
    ctx.setLineDash([2, 3]);
    ctx.beginPath();
    ctx.moveTo(mark, top);
    ctx.lineTo(mark, bottom);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = ctx.strokeStyle;
    ctx.fillRect(mark - 3, y(outstanding(samples[index])) - 3, 6, 6);
  }

  function closest(ms) {
    let best = 0;
    for (let i = 1; i < samples.length; i++) {
      if (Math.abs(samples[i].at_ms - ms) < Math.abs(samples[best].at_ms - ms)) best = i;
    }
    return best;
  }

  function show(next) {
    index = Math.min(samples.length - 1, Math.max(0, next));
    const selected = samples[index];
    const time = formatTime(selected.at_ms);
    const jobs = formatCount.format(outstanding(selected));
    slider.value = String(index);
    slider.setAttribute('aria-valuetext', time + ', ' + jobs + ' outstanding jobs');
    output.textContent = time + ' · ' + jobs;
    workbench.href = './workbench.html' + workbenchRoute('overview', {
      scenario: scenario.name, policy: activePolicy, seed: runByPolicy.get(activePolicy).seed, at: selected.at_ms,
    });
    back.setAttribute('aria-disabled', String(index === 0));
    nextSample.setAttribute('aria-disabled', String(index === samples.length - 1));
    if (comparing) updateComparison(selected);
    const chapter = moments.findLastIndex(moment => moment <= selected.at_ms);
    phase.textContent = chapters[chapter].textContent;
    phase.toggleAttribute('data-fault', inFault(selected.at_ms));
    for (const [i, button] of chapters.entries()) {
      if (i === chapter) button.setAttribute('aria-current', 'step');
      else button.removeAttribute('aria-current');
    }
    draw();
  }

  function updateComparison(selected) {
    comparisonTime.textContent = formatTime(selected.at_ms);
    for (const [policy, count] of comparisonCounts) {
      const points = runByPolicy.get(policy).samples;
      // The stepped line holds the previous observed value until the next sample.
      // Stop at the end of each recording instead of projecting it forward.
      const point = selected.at_ms <= points.at(-1).at_ms
        ? points.findLast(sample => sample.at_ms <= selected.at_ms)
        : null;
      count.textContent = point ? formatCount.format(outstanding(point)) : 'Run ended';
    }
  }

  function renderComparison() {
    compare.setAttribute('aria-pressed', String(comparing));
    comparison.hidden = contrast.hidden = !comparing;
    for (const [policy, count] of comparisonCounts) {
      const label = count.previousElementSibling;
      const alternate = policy === otherPolicy();
      label.toggleAttribute('data-alternate', alternate);
      if (alternate) contrast.lastElementChild.textContent = label.textContent;
    }
  }

  function pause() {
    playing = false;
    cancelAnimationFrame(frame);
    play.textContent = '▶ Play run';
  }

  function tick(now) {
    if (!playing) return;
    const elapsed = timeAt(now);
    const next = closest(elapsed);
    if (next !== index) show(next);
    if (elapsed >= samples.at(-1).at_ms) {
      pause();
      return;
    }
    frame = requestAnimationFrame(tick);
  }

  function start() {
    if (!positioned || index === samples.length - 1) show(0);
    positioned = true;
    playing = true;
    startTime = performance.now();
    startSample = samples[index].at_ms;
    play.textContent = 'Ⅱ Pause';
    frame = requestAnimationFrame(tick);
  }

  function select(policy) {
    if (playing) pause();
    activePolicy = policy;
    renderComparison();
    for (const control of policies) control.setAttribute('aria-pressed', String(control.dataset.policy === policy));
    const prior = samples[index]?.at_ms ?? scenario.measure_recovery_from_ms;
    const run = runByPolicy.get(policy);
    samples = run.samples;
    slider.max = String(samples.length - 1);
    updateCompleted(run.completed);
    updatePeak(run.sampled_peak_outstanding);
    rasterize();
    show(closest(prior));
  }

  for (const control of policies) {
    const wait = quietWait(runByPolicy.get(control.dataset.policy));
    control.querySelector('[data-wait]').textContent = formatCount.format(wait) + ' ms';
    control.style.setProperty('--wait-width', (wait / longestWait * 100) + '%');
    control.addEventListener('click', () => select(control.dataset.policy));
  }
  share.addEventListener('click', async () => {
    pause();
    const url = new URL(location.href);
    url.searchParams.set('policy', activePolicy);
    url.searchParams.set('at', samples[index].at_ms);
    if (comparing) url.searchParams.set('compare', '1');
    else url.searchParams.delete('compare');
    url.hash = 'demo';
    try {
      await navigator.clipboard.writeText(url.href);
      frameURL.hidden = true;
      share.textContent = 'Frame link copied';
      shareFeedback.textContent = 'Frame link copied.';
    } catch {
      frameURL.value = url.href;
      frameURL.hidden = false;
      frameURL.focus();
      frameURL.select();
      shareFeedback.textContent = 'Frame link selected. Press your copy shortcut.';
    }
  });
  share.addEventListener('blur', () => {
    share.textContent = 'Copy frame link';
    shareFeedback.textContent = '';
  });
  play.addEventListener('click', () => playing ? pause() : start());
  speed.addEventListener('change', () => {
    if (playing) {
      const now = performance.now();
      startSample = timeAt(now);
      startTime = now;
    }
    rate = Number(speed.value);
  });
  for (const [control, distance] of [[back, -1], [nextSample, 1]]) {
    control.addEventListener('click', () => {
      if (control.getAttribute('aria-disabled') === 'true') return;
      positioned = true;
      pause();
      show(index + distance);
    });
  }
  compare.addEventListener('click', () => {
    comparing = !comparing;
    renderComparison();
    if (comparing) updateComparison(samples[index]);
    draw();
  });
  for (const [i, button] of chapters.entries()) {
    button.toggleAttribute('data-fault', inFault(moments[i]));
    button.addEventListener('click', () => {
      positioned = true;
      pause();
      const next = samples.findIndex(point => point.at_ms >= moments[i]);
      show(next < 0 ? samples.length - 1 : next);
    });
  }
  heroPlay.addEventListener('click', () => {
    pause();
    show(0);
    play.focus({preventScroll: true});
    container.scrollIntoView({block: 'nearest'});
    if (!reducedMotion.matches) start();
  });

  document.addEventListener('visibilitychange', () => {
    if (document.hidden && playing) pause();
  });
  new IntersectionObserver(([entry]) => {
    if (!entry.isIntersecting && playing) pause();
  }).observe(container);

  slider.addEventListener('input', () => {
    positioned = true;
    pause();
    show(Number(slider.value));
  });
  function seekPointer(event) {
    const rect = canvas.getBoundingClientRect();
    const next = closest((event.clientX - rect.left - x(0)) * end / (x(end) - x(0)));
    if (next !== index) {
      positioned = true;
      show(next);
    }
  }
  canvas.addEventListener('pointermove', event => {
    if (event.pointerType === 'mouse' && !playing) seekPointer(event);
  });
  canvas.addEventListener('click', event => {
    pause();
    seekPointer(event);
  });
  new ResizeObserver(() => {
    const bounds = canvas.getBoundingClientRect();
    width = bounds.width;
    height = bounds.height;
    dpr = Math.min(2, devicePixelRatio || 1);
    canvas.width = Math.round(width * dpr);
    canvas.height = Math.round(height * dpr);
    rasterize();
    draw();
  }).observe(canvas);

  const sharedPolicy = query.get('policy');
  select(runByPolicy.has(sharedPolicy) ? sharedPolicy : 'fair');
  if (Number.isFinite(sharedTime) && sharedTime >= 0 && sharedTime <= end) {
    positioned = true;
    show(closest(sharedTime));
  }
  pause();
  for (const control of [...chapters, ...policies, slider, play, heroPlay, share, speed, back, nextSample, compare]) control.disabled = false;
}

function renderSeedEvidence(report) {
  const rows = pairedQuietWait(report, 'noisy-tenant');
  const body = document.getElementById('seed-results');
  for (const {seed, fair, fixed} of rows) {
    const row = body.insertRow();
    const heading = document.createElement('th');
    heading.scope = 'row';
    heading.textContent = seed;
    row.append(heading);
    row.insertCell().textContent = formatCount.format(fair) + ' ms';
    row.insertCell().textContent = formatCount.format(fixed) + ' ms';
    const inspect = document.createElement('a');
    inspect.textContent = 'Inspect';
    inspect.setAttribute('aria-label', 'Inspect fair queue seed ' + seed + ' in the workbench');
    inspect.href = './workbench.html' + workbenchRoute('overview', {scenario: 'noisy-tenant', policy: 'fair', seed});
    row.insertCell().append(inspect);
  }
  document.getElementById('seed-evidence').hidden = !rows.length;
}

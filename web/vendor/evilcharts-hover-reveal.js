// Hover reveal helpers ported from EvilCharts EChartsLineChart.
// Copyright (c) 2026 Gurbinder. See evilcharts-LICENSE.txt.
// https://github.com/legions-developer/evilcharts/blob/main/src/registry/charts/echarts-line-chart.tsx
function sliceToNull(vals,idx) {
  return vals.map((v,i)=>(i>idx?null:v));
}
function sliceFrom(vals,idx) {
  return vals.map((v,i)=>(i<idx?null:v));
}
export function revealAt(points,index){
  return [sliceToNull(points,index),sliceFrom(points,index)];
}

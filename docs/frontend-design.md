# Workbench design

The frontend keeps observation separate from action. Overview and job pages read recorded benchmark data. The retry lab predicts outcomes under explicit receiver assumptions and has no broker write path. The app is served from the release binary or as static files. Imported reports stay in the browser.

## Reference study

| Reference | Pattern inspected | Decision |
|---|---|---|
| [HorizonX NexusFlow](https://horizonx.so/explore/nexusflow-dashboard) and [Libraries.dev](https://libraries.dev/) | Grid, type hierarchy, emphasis and spacing | Use consistent section rhythm. Keep the workbench as the primary screen. |
| [affectUI workflow timeline](https://www.affectui.com/components/workflow-run-timeline) | Browser-rendered event tracks and preview/code controls | Put the fault window, timeline samples, and incident events together. |
| [Bencho spec inspector](https://bencho.dev/blocks/spec-inspector) and [Kobra grouped table](https://kobra.systems/components/grouped-table) | Persistent context and aligned row-level details | Read the selected job adjacent to the table on desktop, with a scroll-to-inspector action at small widths. |
| [BoardUI data table](https://www.boardui.com/components/data-table) | Filtering, row density and numeric alignment | Keep search, tenant filtering and pagination near the table. Use aligned digits for attempts and times. |
| [beUI charts](https://beui.dev/charts), [Arc UI Horizon chart](https://uiarc.dev/components/blocks/horizon-chart) and [Evil Charts hover-reveal example](https://github.com/legions-developer/evilcharts/blob/main/src/registry/examples/echarts/ex-hover-reveal-echarts-line-chart.tsx) | Inspectable values, aligned axes, reversible series selection | Use a stepped canvas chart with a keyboard-operable time control and a persistent selected-sample readout. |
| [Transitions.dev studio](https://transitions.dev/studio.html?lib=tabs-sliding) | Short transitions, interruption and reduced-motion styling | Limit navigation to a brief opacity/position transition and make recorded playback user-initiated. |
| [Sentry issue details](https://docs.sentry.io/product/issues/issue-details/) and [GitHub Actions log rendering](https://github.blog/engineering/how-github-actions-renders-large-scale-logs/) | Triage context, timeline and bounded lists | Give every job a stable ID and show the terminal outcome, attempts and effect count before milestone details. Page records to keep the DOM small. |

No component source or visual assets from the references were imported. A neutral green and charcoal palette distinguishes completed work, outstanding work, and receiver faults without relying on color for labels.

## Evidence and controls

The timeline presents sampled counters in discrete steps. The user can hover, scrub, play, toggle series, or jump to a recorded recovery event. The job ledger is opt-in during recording. It includes separate claim, retry, lease-expiry and terminal events recorded atomically with the applicable Redis transition. When a report lacks the ledger, job inspection explains how to produce one with the CLI.

The retry lab runs an open-loop dispatch cap and capped exponential backoff against the selected IDs in memory. It has healthy, transient, and persistent receiver outcomes. It does not change a recorded job or send broker commands.

The workbench ships with system fonts and no third-party client dependency. Motion is disabled for view transitions when reduced motion is requested. Chart playback stays explicit, and range and series controls retain keyboard access.


## Landing artwork

`web/media/recovery-coast.webp` was created with the built-in ImageGen tool and encoded as WebP. The workbench uses horizontal navigation and the landing demo supports playback and event jumps from real sample timestamps.

Image prompt:

> Use case: photorealistic-natural. Asset type: editorial web hero photograph. A refined drone photograph directly overhead of pale turquoise Pacific water curling in towards sandy terracotta sandstone on a remote coast. Wide landscape 3:2 composition. Rock is on the right-hand third and upper edge, ocean fills the left and center with two elegant fine white foam lines that split around a small flat sandstone outcrop and meet again downstream. Warm dawn light on rock, rich mineral texture, deep almost forest-green teal in the offshore water, soft water movement, sophisticated travel or architecture magazine photography. Full bleed, realistic, striking from a distance, restful color, no people, no text, no built structures, no graphics, no gradient overlays.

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


## Previous landing artwork

`web/media/recovery-coast.webp` was created with the built-in ImageGen tool and encoded as WebP. The workbench uses horizontal navigation and the landing demo supports playback and event jumps from real sample timestamps.

Image prompt:

> Use case: photorealistic-natural. Asset type: editorial web hero photograph. A refined drone photograph directly overhead of pale turquoise Pacific water curling in towards sandy terracotta sandstone on a remote coast. Wide landscape 3:2 composition. Rock is on the right-hand third and upper edge, ocean fills the left and center with two elegant fine white foam lines that split around a small flat sandstone outcrop and meet again downstream. Warm dawn light on rock, rich mineral texture, deep almost forest-green teal in the offshore water, soft water movement, sophisticated travel or architecture magazine photography. Full bleed, realistic, striking from a distance, restful color, no people, no text, no built structures, no graphics, no gradient overlays.

## Landing design guidelines

1. **Lead with the task.** Establish queue recovery in the headline and make replay the first action. Keep navigation horizontal. Bring the actual workbench and its evidence within one click. Linear puts a working product surface next to its pitch. Resend makes the first developer action immediate. [Linear](https://linear.app/) · [Resend](https://resend.com/)
2. **Give the page one visual signature.** Use quiet typography, aligned edges, a dark ink canvas and a warm paper reading surface. Reserve amber for the fault window. Use one ordered-dither visualization, where the height represents sampled outstanding jobs. Vercel gives a single graphic room to read, and Raycast builds its visual language around an interaction specific to its product. [Vercel](https://vercel.com/) · [Raycast](https://www.raycast.com/)
3. **Make motion explain a change.** Move the dithered field and cursor with the recorded timeline. Play on explicit request, pause out of view, and let readers switch policy or seek without waiting. Respect reduced motion across counters, scroll, and playback. Provide a stable keyboard control and a textual sample readout.
4. **Layer the proof.** Start with the recorded incident, then give readers the benchmark numbers, failure cases, and the commands to reproduce a run. Separate instantaneous samples from whole-run metrics. Stripe progressively moves from product story to examples and implementation. [Stripe](https://stripe.com/)
5. **Use the same page at every width.** Keep the content order, touch-size controls, and current phase at narrow widths. Stack the interface instead of cropping it. Avoid hover-only information. Check keyboard, reduced-motion, mobile, and deployment under a path prefix.

The dithered field uses ordered quantization of sample height and measured receiver fault intervals. The cursor marks the sample under inspection and the stepped trace retains the actual values. Dither cells form a texture and carry no per-job meaning.

The landing layout gives the replay the full page width to keep the trace and policy comparison legible at the same time. Both quiet-tenant wait measurements are presented on a shared linear scale. The policy selector switches the plot at the nearest recorded sample, and a frame link restores the selected policy and recorded time.

The replay toolbar lets readers move one sample with Back or Next, change playback speed, and show both policies on the same chart. The second line is dashed and the readout lists both counts at the cursor time. Between samples, it displays the latest recorded count for that policy up to the cursor. Frame links preserve comparison mode.

### From replay to evidence

The workbench link opens the same scenario, policy, seed, and recorded sample. The job walkthrough uses the crash event to identify the affected job and joins it to the attempt history. The crash marker establishes that an effect already existed. The ledger supplies the final effect count.

The landing page lists the quiet tenant's p95 queue wait for each seed measured under both policies. The retry workbench shows the effect of halving dispatch rate while holding job selection, attempt budget, backoff, and receiver behavior fixed. The simulation assumes immediate outcomes and reports dispatch times.

# Applet guide

This starter is the template for an Aruna applet: a static Vue site that Aruna builds, previews,
and (after approval) serves on its own host.

The exact files shown during preview are what gets approved and served. Nothing is rebuilt at
approval time.

## Build

- `npm run build` outputs the site to `dist/`. The Aruna builder runs the exact same command.
- During previews, the builder sets `ARUNA_PREVIEW_SOURCE_MAP=1`. The `aruna-source-map.ts` plugin
  then emits `dist/aruna-source-map.json` to map page elements back to source lines without
  changing any other build output.
- Do not add `data-aruna-source` or similar attributes to the markup manually.
- Client-side routing works automatically: requesting a path without a file extension and without a
  matching file returns `index.html`.

## Libraries

The starter pre-installs these libraries so applets stay consistent and build without network
access:

| Library | Version | Use for | License |
| --- | --- | --- | --- |
| `vue` | 3.5.46 | framework | MIT |
| `vite` | 8.4.0 | bundler | MIT |
| `typescript` | 6.0.3 | language | Apache-2.0 |
| `tailwindcss` | 4.3.5 | styling | MIT |
| `reka-ui` | 2.12.0 | accessible component primitives | MIT |
| `@lucide/vue` | 1.84.0 | icons | ISC |
| `echarts` | 6.1.0 | charts | Apache-2.0 |
| `three` | 0.187.0 | 3D views | MIT |
| `@tanstack/vue-table` | 9.3.1 | tables | MIT |
| `maplibre-gl` | 6.20.0 | maps | BSD-3-Clause |
| `papaparse` | 5.7.1 | CSV parsing | MIT |

- Reach for these libraries first before adding dependencies.
- You may add other packages whose license is outside the GPL family (GPL, LGPL, AGPL). Pin every
  added package in `package-lock.json`.
- Packages outside the starter are fetched through the operator's npm mirror. Without a mirror,
  builds can use only the pre-installed packages listed above.
- `@vitejs/plugin-vue` and `@tailwindcss/vite` are included as starter build plugins.

## Components

`src/components/ui/` contains shadcn-vue style components (`button`, `card`, `input`) built on
`reka-ui`.

- shadcn-vue is source code copied into the project (it is not an npm package), so never install
  it as a dependency.
- To add a component, copy its source from shadcn-vue into `src/components/ui/`.
- Use the local `cn` helper from `src/lib/utils.ts` to join class names. It does not resolve
  conflicting Tailwind classes, so pass one class per property.

## Talking to Aruna

An applet talks only to its own origin.

- Send all Aruna calls to `/_aruna/` on the applet host.
- The gateway attaches the visitor's session automatically, so applet code never sees a token.

| Route | Use |
| --- | --- |
| `/_aruna/session` | Who the visitor is and what the applet may do for them |
| `/_aruna/uploads` | Upload a visitor's file |
| `/_aruna/submissions` | Submit a form or a dataset |
| `/_aruna/runs` | Start a run or list runs |
| `/_aruna/runs/<run_id>` | Read one run |
| `/_aruna/runs/<run_id>/results` | Read a run's results |

- `src/lib/aruna.ts` exports `arunaFetch`, `arunaJson`, `signIn`, and `signOut` for these routes.
  Request and response bodies are documented in the node's API reference.
- Calls that modify state must come from the applet page itself, which standard `fetch` calls
  satisfy.
- A missing session returns `401`; call `signIn()` to send the visitor to sign in.

## Browser limits

The gateway enforces a strict Content Security Policy:

- Scripts, styles, fonts, images, and data must load from the applet's own origin.
- Bundle every asset, including map tiles and fonts. Load nothing from a CDN or external host.
- Inline scripts and `eval` are blocked. Inline styles and `<style>` elements are allowed.
- `data:` and `blob:` URLs work for images and fonts, and `blob:` works for workers.
- The applet can be framed only by origins its owners explicitly allow for embedding.

## Variants for the preview

You can mark alternative layouts or styles so creators can compare them live in the preview:

```html
<header data-aruna-part="intro" data-aruna-option="plain">...</header>
<header data-aruna-part="intro" data-aruna-option="bold" hidden>...</header>
```

- Give every option of one part the same `data-aruna-part` and a distinct `data-aruna-option`.
- Leave the default option visible and add a static `hidden` attribute to every alternative. Keep
  these attributes directly in the template instead of using `v-if` so the preview can switch
  between them.
- Visitors to the approved applet see the option without `hidden`.

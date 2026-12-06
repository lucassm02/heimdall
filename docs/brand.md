# Heimdall brand guide

**AI Execution Gateway**

*Trust the agent. Control the execution.*

## What the name says

Heimdall is a supervised execution gateway for AI agents. The agent asks to run a command. The operator decides whether it runs, and the history shows what ran and who authorized it.

In Norse mythology, Heimdall guards the bridge between worlds and decides who crosses. The product plays the same role: nothing reaches your systems without passing the guardian. Write **Heimdall** with a capital H. The project was called Sentry up to version 0.5. The first time the product is introduced, put the descriptor **AI Execution Gateway** under the name. In Portuguese material, the tagline reads *Confie no agente. Controle a execução.*

## Symbol and color

The symbol is the guardian seen from the front: a faceted helmet over broad shoulders, with a dark visor and a gem in the center. At the base, a gateway cut out of the silhouette marks the passage of authorized actions. The left faces are lit and the right faces are in shadow. When resizing, keep the visor, the gem and the gateway opening visible.

| Color | Hex | Use |
| --- | --- | --- |
| Light cyan | `#8FE9FF` | Lit faces of the helmet |
| Cyan | `#38BDF8` | Mid faces and interface highlights |
| Petrol blue | `#1596C7` | Faces in shadow |
| Deep blue | `#0A5A8C` | Darkest shadow on the shoulders |
| Background blue | `#0B1626` | Background of the main logo and the visor |
| Blue white | `#F5F8FC` | Name on dark backgrounds |

## Choosing a logo

| Situation | File | Suggested on-screen size |
| --- | --- | --- |
| Header, documentation or the opening of a presentation | `logo/heimdall-horizontal-dark-3840.png` (main) | 288 px wide or more |
| The same, on your own dark background | `logo/heimdall-horizontal-transparent-3840.png` (light lettering) | 288 px wide or more |
| When the descriptor would be too small to read | `logo/heimdall-wordmark-dark-3840.png` or `logo/heimdall-wordmark-transparent-3840.png` | 160 px wide or more |
| Avatar, collapsed menu or a button that already names the product | `icon/heimdall-icon-transparent-*.png` or `icon/heimdall-icon-dark-*.png` | 24 px wide or more |
| Browser tab | `icon/heimdall.ico` or `icon/heimdall-icon-transparent-32.png` | 16, 32 or 48 px |

The `-dark` versions have a solid blue background. The `-transparent` versions have light lettering on a transparent background, for use on dark backgrounds. Keep clear space of at least a quarter of the symbol's width around it, except in the favicon.

## Typography and layout

The name uses a bold geometric sans and the descriptor the same family at regular weight. In pages and interfaces, use `"Segoe UI", system-ui, sans-serif`.

On covers, set the tagline as a separate line under the logo, outside its margin. In navigation icons and avatars, use the symbol alone.

## Files

Everything lives in [`docs/assets/`](assets/):

- **logo/**: horizontal logos at 3840 px. `heimdall-horizontal-*` includes the descriptor and `heimdall-wordmark-*` is the name only, each in `-dark` (blue background) and `-transparent`. `heimdall-horizontal-dark-1536.png` is the original at 1536 × 512 px.
- **icon/**: the symbol from 16 to 2048 px, in `-dark` and `-transparent`, plus `heimdall.ico` with several resolutions.
- **vector/**: `heimdall-icon.svg`, the symbol as a vector.
- **banner/**: `heimdall-github-social-banner.png` (1280 × 640 px), the repository preview on social networks.
- **screenshots/**: console screenshots used in the README.

The desktop app icons live in `console/src-tauri/icons/` and the web console's in `console/public/`.

When the logo alone identifies the product, use the alt text `Heimdall — AI Execution Gateway`. When the name is already written next to the icon, use `alt=""` to avoid reading it twice.

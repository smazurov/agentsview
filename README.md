# agentsview (hl fork)

This branch holds only the build workflow for a homelab deployment. It builds
upstream [`kenn-io/agentsview`](https://github.com/kenn-io/agentsview) `main`
with the patch branch `feat/pi-raw-capture` applied, daily and on demand.

- Image: `ghcr.io/smazurov/agentsview:latest`, a private package, also tagged
  per upstream/patch pair. The collector binary is `/usr/local/bin/agentsview`
  inside it.

The `main` branch mirrors upstream and is not built here.

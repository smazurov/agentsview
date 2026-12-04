# agentsview (hl fork)

This branch holds the build workflow for a homelab deployment. It builds the
`SOURCE_COMMIT` pinned in [`.github/workflows/build.yml`](.github/workflows/build.yml)
from [`kenn-io/agentsview`](https://github.com/kenn-io/agentsview). The workflow
runs daily and on demand, skipping commits that are already published unless
forced.

The pin is from [PR #2618](https://github.com/kenn-io/agentsview/pull/2618) for
hosted Pi capture and includes the upstream [hosted pricing fix](https://github.com/kenn-io/agentsview/pull/3473).
No patches are merged in CI. Once hosted Pi capture lands upstream, update the
pin to a verified commit from `main`.

The private image is `ghcr.io/smazurov/agentsview:latest`, also tagged as
`sha-<commit>`. The collector binary is `/usr/local/bin/agentsview` inside it.

The `main` branch mirrors upstream and is not built here.

# AgentsView homelab build

The homelab uses the official upstream image pinned in
[hl-komodo](https://github.com/smazurov/hl-komodo/tree/main/stacks/agentsview).
Upstream includes [hosted Pi capture](https://github.com/kenn-io/agentsview/pull/3790)
and [hosted pricing refresh](https://github.com/kenn-io/agentsview/pull/3473).

The manual [build workflow](.github/workflows/build.yml) reproduces the private
image from the pinned Pi capture branch commit. It publishes to the fork's
GHCR package and does not update the homelab deployment.

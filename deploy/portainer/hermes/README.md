# Hermes Portainer stack Compose

`docker-compose.yml` is the Compose text currently stored by Portainer for stack `hermes` (stack ID 38) at the time this snapshot was copied. It is intentionally separate from the Hermes source repository's root `docker-compose.yml`: the source file defines a `gateway` + `dashboard` build, while the deployed stack uses one prebuilt `hermes` service and deployment-specific mounts, ports, and an external network.

Portainer stack environment values are **not** included here. Compose references those values by variable name; keep their actual values in Portainer or another approved secret store, never in Git. This file alone is therefore not a complete secret-bearing deployment bundle.

The stack uses the external Docker network `oe-linear-broker-private`. The raw Portainer StackFileContent had SHA-256 `d4a78c7a7d2f8b9ebc90d2a74e8d934ee0293ae71d6340017352e389c4642020`; the tracked copy removes one extra trailing blank line and has SHA-256 `90f5263a0e27c689ff26f2fa3b08a37896c20ce24845012dc421d547d7ed08ee`.

This is a source-controlled snapshot only. It has not been applied back to Portainer.

# Grax frontend

A pnpm workspace with two packages:

- `packages/wire` (`@grax/wire`): the wire format. It imports nothing else and makes no requests.
- `packages/client` (`@grax/client`): the only package that makes requests.

`test-page/` is a minimal page that uses the client.

## Setup

Use the Node version in `.node-version` and the pnpm version in `package.json`. Install from this
folder:

```sh
pnpm install --frozen-lockfile --ignore-scripts
```

## Gate

```sh
pnpm gate                  # every stage, in order
pnpm gate --only lint      # one stage; not a gate result
```

Stages so far: install, format, lint, types, unit, build, licences. Install and licences ask the
public npm registry about every locked package, so they need the network. The build holds the
notices of what it ships in `THIRD-PARTY-NOTICES.txt`; `licences` reads the last build. Built and test output goes to
`target/frontend/` in the repository root; a file written anywhere else fails the gate.

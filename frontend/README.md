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

The size stage needs the headless browser, installed once with
`pnpm exec playwright install --only-shell chromium` (a download).

`fixtures` decodes the server's wire fixtures in `crates/grax-wire/fixtures/v2/`; every case
must be handled or listed as pending.

Stages so far: install, format, lint, types, unit, fixtures, build, size, licences. Install and licences ask the
public npm registry about every locked package, so they need the network. The build holds the
notices of what it ships in `THIRD-PARTY-NOTICES.txt`; `size` and `licences` read the last build. `build`
also refuses inline code, `eval`, telemetry calls and external references in what it emits. `size`
loads the built page from a server on 127.0.0.1 that sends the database server's page headers, allows
requests for built files only (the page must set `data-ready` on its root element when its first
work is done), fails on any policy violation (in workers too), and limits what was loaded to 1,048,576 bytes gzipped. Built and test output goes to
`target/frontend/` in the repository root; a file written anywhere else fails the gate.

# Plan: Clear the high and critical Dependabot alerts in emberflow

Branch: `claude/project-thread-1bunog` off `master`.

## Goal

Dependabot shows about 95 open alerts on `package-lock.json` (5 critical, 17 high by
`npm audit`). The newest (Dec 9) are cross-spawn GHSA-w3gc-668g-rf8f (high, Windows
command injection) and node-forge GHSA-2g46-22mc-6gwp (high). Every alert is on a
**transitive** dependency, and every high or critical one has a fix inside the semver
ranges already declared, so a lockfile refresh clears them with no code change.

Who is exposed:

- **emberflow itself:** `package-lock.json` is not published to npm (`files` lists
  only `lib/`, `src/sample-custom` and `firestore.indexes.json`). The alerts affect
  this repo's dev and CI installs only. cross-spawn, handlebars, js-yaml, glob and
  minimatch are dev tooling (eslint, jest, ts-jest) and need Windows or untrusted
  input to matter.
- **baisic-topics:** it resolves emberflow's dependencies through its own lockfiles
  (`package-lock.json` and `functions/package-lock.json`), so this PR does not change
  what baisic-topics runs. Those lockfiles need their own refresh (separate work).

## Out of scope

- Major upgrades that `npm audit fix --force` proposes: firebase-admin 14 (a peer
  dependency; it would also break consumers), eslint 9/10, @typescript-eslint 8,
  jest downgrades. They only clear **moderate** alerts (uuid via google-gax, glob and
  minimatch via jest/eslint, ts-deepmerge via firebase-functions-test).
- `overrides` in package.json: not needed for any high or critical alert.
- Any `src/` change, version bump or npm publish. Nothing shipped to consumers changes.

## Steps

1. `npm ci`, then `npm audit fix` (no `--force`). This refreshes the lockfile inside
   existing ranges (cross-spawn 7.1.2, websocket-driver 0.8.3, protobufjs 7.6.6,
   handlebars 4.7.10, proxy-addr 2.0.8, firebase-admin 13.10.0 which drops
   node-forge, and others).
2. `npm update brace-expansion` to move the 1.x copy under eslint-plugin-import's
   minimatch 3 from 1.1.12 to the latest 1.x (audit fix leaves it behind).
3. Confirm `package.json` is unchanged and only `package-lock.json` moved.

## Tests

- `npm audit` reports **0 high and 0 critical**; only moderates listed in Out of scope remain.
- `npm run check` (typecheck, lint, 442 jest tests) and `npm run build` pass unchanged.
- After merge, Dependabot closes the high and critical alerts on its next scan.

## Local checks

`npm ci && npm run check && npm run build && npm audit`

## Versioning and gating

None. No logic, entity or app version is touched, and `package.json` keeps 2.4.0, so
no npm publish and no bump in baisic-topics is needed.

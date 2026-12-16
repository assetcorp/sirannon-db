# Contributing to Sirannon

Thanks for your interest in Sirannon. This guide covers how to set up the repository, run the checks, and propose a change.

## Prerequisites

- Install Node.js 22.20.0 or newer.
- Use the pnpm version pinned in `package.json`. Run `corepack enable`, and pnpm will match it.
- Install Zig 0.16.0 on Linux and Windows. On macOS, install Xcode Command Line Tools for their C and C++ compilers.
- Install `unzip`, and make it available on `PATH`.

## Set up the repository

```bash
git clone https://github.com/assetcorp/sirannon-db.git
cd sirannon-db
pnpm install
```

## Run the checks

Build the three native test libraries from the TypeScript package first:

The VFS and Sirannon SQLite builds support Windows targets. The Expo SQLCipher test build supports Linux and macOS targets, so Windows contributors must execute the complete build and test sequence inside WSL or on a Linux or macOS machine.

```bash
cd packages/ts
pnpm build:vfs
pnpm build:sqlite
pnpm build:expo-sqlcipher
cd ../..
```

Then run the same library checks that continuous integration runs:

```bash
pnpm lint
pnpm typecheck
pnpm build
pnpm check:bundle
pnpm check:types
pnpm check:api
SIRANNON_REQUIRE_STREAMING_EXTENSION=1 \
SIRANNON_REQUIRE_SIRANNON_SQLITE=1 \
SIRANNON_REQUIRE_EXPO_SQLCIPHER=1 \
pnpm test --skip-nx-cache
```

The three `SIRANNON_REQUIRE_*` settings make the test suite fail when a native library is absent. `--skip-nx-cache` forces Nx to execute the suite against the libraries that you have built for the current machine. Use `pnpm format` to apply Biome's formatting before you repeat the checks.

The replication end-to-end, failover, and soak suites run from the TypeScript package. The end-to-end and soak suites need no Docker: they run two nodes in one process over loopback gRPC. Only the failover suite starts Docker containers, which it uses for a three-member etcd cluster and for Toxiproxy fault injection. The `Failover` workflow runs that suite on every pull request and on every push to `main`, and the workflow fails when Vitest skips any scenario.

```bash
cd packages/ts
pnpm test:e2e        # replication end-to-end scenarios
pnpm test:failover   # Docker-based failover conformance
pnpm test:soak       # long-running soak run
```

The benchmark suite runs from `benchmarks/server`. See [`benchmarks/server/README.md`](benchmarks/server/README.md) for how to run it against Postgres. The write-up generator reads the latest committed run and rewrites [`BENCHMARKS.md`](BENCHMARKS.md) from it.

## Repository layout

- `packages/ts` contains the TypeScript library: the core engine, the server and client subpaths, replication, the transports, and the SQLite drivers.
- `packages/spec` contains the language-agnostic specification that every implementation follows, along with its test vectors.
- `packages/ts/examples` contains runnable example projects for Node.js, the browser, the client-server path, and a distributed cluster.
- `benchmarks` contains the benchmark suite: the Python harness under `benchmarks/server`, the report generator under `benchmarks/writeup`, and the cloud provisioning under `benchmarks/cloud`.

## Conventions

- Let Biome format the code. Do not hand-format around it.
- Install dependencies at an exact version with `pnpm add -E`, so the lockfile stays deterministic.
- Anything that changes a wire format, a protocol, or a replication invariant starts from [`packages/spec`](packages/spec), because the specification is a cross-language contract. A change there affects every future implementation.

## Ways to help

Code is one way to help, and it is not the only one. You can improve the documentation, add or clarify an example, write a reproduction for a bug, or sharpen the benchmarks. Each of these is a valued contribution.

## Propose a change

- For a small first change, look for issues labelled `good first issue`.
- For a bug, open an issue with the bug template so the report includes the version, the runtime, and a reproduction.
- For a larger change, open an issue to discuss the design before you write the code.

## Release the npm packages

Before you release a change to failover, idle databases, or backups, run the full-size failover test on a Linux machine with systemd, because `--isolate` limits each of the three nodes to 2 CPU cores and 2 GiB of memory through `systemd-run`. The test creates 60,000 encrypted databases and crashes one node under live traffic. It passes when `loadtest/hosted.mjs` exits with code 0, which means that at least 99% of the affected databases confirm a majority write within five seconds of the crash, every acknowledged write is on every node and in the restored backups, and no node goes above 2 GiB.

Build `packages/ts` with `pnpm build` and `pnpm build:sqlite`, and start a local etcd instance with an empty data directory before each test. Creating the databases is the slowest step, so save them on the first test with `--save`, and start later tests from that copy with `--from`:

```bash
export SIRANNON_ETCD_ENDPOINT=http://127.0.0.1:2379
node loadtest/hosted.mjs --isolate --small-pages --lose-standby --save ~/sirannon-failover
node loadtest/hosted.mjs --isolate --small-pages --lose-controller --from ~/sirannon-failover
```

The first command crashes a standby node, and the second crashes the node that holds the controller lease. Keep about 60 GB free, because the working folder of a full test reached 28 GB and you will need room for the saved copy beside it. `hosted.mjs` stops with an error when the etcd instance already holds the saved keys. Save a new copy whenever a change alters how Sirannon stores data.

A push to `main` builds and uploads the native SQLite and streaming extension binaries. To stage a release, dispatch the [Publish workflow](https://github.com/assetcorp/sirannon-db/actions/workflows/publish.yml) from `main`. Choose `latest` with a stable version or a version increment. For a prerelease, enter an exact version such as `0.5.0-rc.1` and choose `next`. A prerelease uses that version in the package tarballs and leaves the version on `main` unchanged.

The default dry run previews the release. Clear **Dry run** to stage all 14 packages at the selected version with provenance. If the workflow creates the stable release but fails before staging, dispatch it from that release's `v<version>` tag with **republish** selected.

Before the first release, configure the GitHub Actions trusted publisher for each package on npmjs.com with repository `assetcorp/sirannon-db`, workflow `publish.yml`, and environment `npm`. Grant only the `npm stage publish` permission. This applies to `@delali/sirannon-db`, `@delali/sirannon-sqlite`, and all six platform packages for each native binary family.

If a staging job loses its response from npm, check **Staged Packages** on npmjs.com. Compare the package name, version, dist-tag, and SHASUM with the original staging job's log. Keep a matching entry in the batch. Rerun only the individual jobs for missing packages using the original workflow run. Resolve any checksum or tag mismatch before approval.

Once all 14 entries match the intended release, approve them in one batch with two-factor authentication. Each version goes live only after a maintainer approves it.

## Licence

By contributing, you agree your contribution is licensed under the Apache-2.0 licence that covers the project.

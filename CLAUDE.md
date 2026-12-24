# swarmfs — CLAUDE.md

Persistent brief for Claude Code. Read this first, every session. Keep it updated as
decisions change; treat it as the source of truth over any single conversation.

## What this is

`swarmfs` is an [fsspec](https://filesystem-spec.readthedocs.io/) backend for
[Ethereum Swarm](https://docs.ethswarm.org/), talking to a [Bee](https://github.com/ethersphere/bee)
node over its HTTP API. Installing it makes Swarm a first-class storage backend for the
entire Python data ecosystem — pandas, dask, zarr, xarray, pyarrow, DuckDB — via URLs like
`bzz://<reference>/path/to/file.parquet`.

## Primary audience (drives priorities)

"Data people who should be able to ignore that it's Swarm." The read path and the
pandas/dask/zarr experience matter most. Swarm-native mutable-filesystem use
(feed-mounted writes) is a real but secondary audience — build the read story first.

## Names and identifiers (decided)

- Package / import name: `swarmfs` (confirmed unclaimed on PyPI).
- Main class: `SwarmFileSystem`.
- Protocols: `bzz://` (immutable, content-addressed) and `bzzf://` (feed-backed, mutable).
- File class: `SwarmFile`.

## The core impedance mismatches (why this isn't just another HTTP backend)

1. **Content-addressing vs. mutable paths.** Writing to Swarm produces a *new* reference;
   the old root is unchanged. Resolution: copy-on-write commit model. Writes are staged,
   then a commit builds a new Mantaray manifest, uploads only changed nodes+data, and
   yields a new root reference. Map this onto fsspec's existing `transaction` context
   manager. Every commit is automatically a snapshot (free versioning/rollback).
2. **Stable identity.** A root hash that changes on every write is hostile to config files
   and pipelines. Feeds provide a stable pointer: `bzzf://<owner-or-ens>/<topic>/path`
   resolves through a feed to the latest root manifest; commit updates the feed. This is
   the mutable filesystem; `bzz://` is immutable.
3. **Payment.** Writing costs money and needs a valid postage stamp (batch). Stamps live in
   `storage_options`. A stamp manager checks usability/TTL *before* a commit and fails early
   with a useful error, never a mid-write 402. Payment is also *ongoing*: when a batch
   expires its chunks stop being paid for and become the first candidates for eviction,
   so treat expiry as loss (the exact window is unpredictable) — see "Stamp lifecycle".

## The listing problem (CRITICAL architectural point)

Bee has **no server-side manifest-listing endpoint** today. To implement `ls`/`find`/`glob`
we must traverse the Mantaray trie **client-side**, fetching nodes via `/bytes` chunk by
chunk. This is the single biggest piece of real engineering in the project.

- A feature request for a server-side listing (+ mutation) endpoint has been filed upstream
  (full text in `docs/bee-feature-request.md`), tracked as **ethersphere/bee#5535**
  (https://github.com/ethersphere/bee/issues/5535). Open, no maintainer reply when
  filed; a read-only listing implementation is being prototyped on a bee fork (Go —
  new `pkg/api` handler over the existing `WalkNode`/`LookupNode` primitives, scoped to
  the read path with mutation as a follow-up). It is NOT on this project's critical path.
  Still open on 2026-11-13, with its read path (bee#5537).
- **Ant has it.** Asked to match the proposal before its own listing hardened
  (freedom-hq/ant#61), Ant v0.5.78 serves `GET /v0/manifest/{reference}/{prefix}` with
  `delimiter`, `limit`, `after` and `sizes` (ROADMAP.md, "Later / opportunistic", has the
  differences). The server-side `ListingBackend` can be built against it; it is not begun.
- **Ant tests itself against swarmfs.** Since v0.5.78 its CI runs vectors made by swarmfs
  at commit `3dc57b5` (their `scripts/swarmfs_vectors.py`, asked as freedom-hq/ant#62):
  chunk addresses, splitter roots up to 64 MiB, single-owner chunks and feed updates, and
  Mantaray manifests, most of them byte-equal in both directions. They found two defects
  in Ant, both fixed there: a listing that mangled names split inside a UTF-8 character,
  and a plain splitter that wrapped a lone reference where Bee and swarmfs carry it up
  (ant#234: at 524,289 bytes the last byte read back wrong). So a change to what the
  splitter, the chunk and feed addressing or the Mantaray writer produce is now also a
  change to another implementation's reference: say so in CHANGELOG.md when one happens.
- **This whole approach assumes CURRENT Bee features (client-side trie traversal).** It should
  be revised depending on the status of issue #5535: if/when the server-side manifest listing
  (and mutation) endpoint ships, the design becomes significantly more efficient — listing
  collapses from O(trie nodes) round trips to O(pages), and the client-side Mantaray walk
  becomes a fallback rather than the primary path. Check the issue's status at the start of
  planning any listing/write work, and update this file and `ROADMAP.md` accordingly.
- **Design for a dual read path with capability detection.** Probe for the server-side
  endpoint (via Bee version from `/health`, or by trying it once and caching the result per
  filesystem instance). If present, use it. If absent, fall back to client-side trie walking.
  When the endpoint eventually ships, the speedup arrives with no swarmfs release needed.
- v0 ships on the client-side path so it works against **today's** network and public gateways.
- **The walk is concurrent, but the round trips are irreducible** (2026-09-22).
  `NodeStore` prefetches each node's children under a bounded semaphore
  (`DEFAULT_CONCURRENCY = 16`) while `iter_files`/`list_directory` stay
  ordered depth-first walks: same entries, same order, **same number of
  fetches** — only the waiting overlaps. Measured on real nodes with a
  2,000-file dataset (2,224 fetches): local Bee 2.6 s → 1.6 s (1.7x, because
  there the bottleneck is this process's CPU at ~1.2 ms/fetch, not latency),
  public gateway 18.0 s → 3.1 s (5.9x at 158 ms/fetch). Two ceilings, both
  worth knowing: client CPU on a local node, and *fan-out* everywhere — only
  one node's children are warmed at a time, so a flat `part.00000…` dataset
  (branching by decimal digit) never has more than ten fetches in flight.
  `list_directory`'s prefetch follows its pruning rule exactly, or listing a
  directory would fetch every subdirectory node it only means to name — that
  regression is pinned by a test. Cutting the *count* needs the root index
  or bee#5535.
- **The root index (`index=True`, decided + implemented 2026-09-22)** is the
  count-cutter: `.swarmfs/index.json` at the manifest root lists every
  entry's path, reference, size and metadata, and `IndexedListingBackend`
  answers `ls`/`find`/`info` from that one fetch — the third backend behind
  the capability seam, so bee#5535 can still drop in beside it. Live on
  2,000 files: `find()` 2.22 s → 0.05 s, `ls(detail=True)` 44.6 s → 0.31 s
  (the index carries sizes, which otherwise cost a HEAD each); 369 KiB of
  plain JSON. **Off by default because it changes the root** — an indexed
  manifest is no longer the same reference as a plain bee upload of the
  same tree. Four decisions worth keeping:
  - **Maintained incrementally**: a commit reads the parent's index and
    applies its own writes/removes. The only full walk is adopting a
    manifest that has no index yet, once.
  - **A commit with indexing off DELETES an index it finds.** Otherwise a
    writer that stopped maintaining it would leave a file that answers
    listings with content that is no longer there — the one way this
    feature could corrupt what readers see.
  - **Reading uses an index whenever present, verification included.** It
    is reached *through* the manifest, so its chunks are verified like any
    other, and it is the publisher's claim about the publisher's own
    content — an endpoint cannot forge one, which is what `verify` defends
    against.
  - **`.swarmfs/` is reserved**: hidden from listings (it is bookkeeping,
    not content) but answered honestly when asked for by name, because
    reading it is how you debug an index. In local-first mode it is
    journaled as *structure*, evictable before payload.

## The two hard engineering artifacts

1. **A Python Mantaray codec** (`swarmfs/mantaray/`). Bee gives no "list manifest" endpoint,
   so we parse and build the binary Mantaray trie ourselves. Needed for: listing (walk the
   trie via `/bytes`), and writes (patch the trie so changing one file in a big collection
   only re-uploads the affected path). Consider extracting as a standalone `mantaray-py`
   package later — it's independently useful. Reference implementations to study:
   `ethersphere/mantaray-js` and Bee's own `pkg/manifest/mantaray` (Go).
2. **The commit engine** (`swarmfs/commit.py`). Staging strategy (memory + local spool),
   parallel chunk uploads with tags for progress, building/patching the manifest, the
   feed-update step for `bzzf://`.

## v1 write semantics (decided, implemented)

- **Copy-on-write staged commits.** Writes stage on the filesystem instance; a commit
  validates the stamp first (fail early, never a mid-write 402), uploads data blobs in
  parallel, patches the Mantaray trie client-side (O(path depth) node re-uploads — proven
  against the real-Bee fixture), and yields a new root. Old roots are untouched: every
  commit is a snapshot.
- **Autocommit vs. transaction.** Outside a transaction every write op commits
  immediately. Inside ``with fs.transaction:`` everything is one commit per manifest
  lineage; rollback on exception discards staging having uploaded nothing.
- **Where does the new root go?** (old open decision — resolved: neither loudly nor
  quietly, but *queryably*.) The instance keeps an old→new root map: reads through the
  original URL see the latest committed state (read-your-writes), `fs.latest(ref)`
  returns the current head, `fs.commit_log` the history. Fresh manifests start at the
  pseudo-reference `bzz://new/...` (or `new-<suffix>` for several in one instance).
- **Lineage discipline.** Staging is keyed by each lineage's *origin* root and commits
  are serialized per instance, so concurrent writers (zarr writes chunks concurrently)
  extend one lineage instead of forking it. Content-addressing corner: committing
  identical content yields an identical root — never record an identity mapping
  (it makes head-resolution loop forever; found via xarray's double group-metadata write).
- **Metadata on write** (old open decision — resolved): emit bee-style `Content-Type`
  (guessed from the filename unless given) + `Filename`, matching what bee's own
  uploader produces (verified against the captured fixture).
- `mkdir`/`makedirs` are no-ops (directories are implicit in manifests). Write spool:
  `tempfile.SpooledTemporaryFile`, 16 MiB memory threshold (old open decision — resolved).
- Removing a directory's last file prunes the empty intermediate nodes (deliberate,
  small deviation from bee's Remove, which leaves empty nodes behind).

## Convenience surface & API tiers (decided, implemented)

- **`fs.upload(local_path) -> str` / `fs.download(rpath, lpath)`** are the
  hello-world one-liners; the README leads with them (the data-stack story comes
  second — nobody trusts the killer feature until the trivial round trip works).
  `upload` embraces the Swarm-native shape: the destination address is the
  *result* of a write, returned as the value. A single file is one direct
  `POST /bzz` through `SwarmClient` — deliberately NOT routed through the
  commit engine or fsspec's generic machinery (they add nothing for one file);
  a directory reuses the commit engine as a fresh manifest. Both paths hit
  `StampManager` first (fail early) and respect gateway policy via `_setup`.
  `upload(lpath, rpath)` (rpath given) keeps fsspec's base-class alias-of-put
  contract; `download` is an alias of `get`.
- **Generic `fs.put(local, "bzz://...")`** must never succeed in a way where the
  caller can't recover the reference. A bare/invalid destination raises a
  ValueError pointing at `fs.upload()` (and `bzz://new/…` + `fs.latest`). Put
  into an existing manifest path works normally (stage + commit). The generic
  `_get_file`/`_put_file` contract stays correct and tested — dask/rsync/
  third-party code calls it without knowing it's Swarm.
- **Three-tier public API**: raw HTTP (documented curl example, no shame in it)
  → `swarmfs.SwarmClient` (exported; direct async Bee calls with the shared
  endpoint resolution, no filesystem semantics) → `SwarmFileSystem`/fsspec.
  The middle tier has a blocking twin, `SyncSwarmClient` — the sync methods
  are generated from SwarmClient's coroutines (same signatures/docs, kept in
  lockstep by a test) and run on fsspec's shared background loop, the same
  trick fsspec uses for the fs object. Client-tier open items, deliberately
  not done yet: `stamp="auto"` resolution at this tier (safe — delegate to
  the same StampManager, explicit stamp skips resolution; just not needed
  yet) and exporting `VerifyingReader` for verified reads over an untrusted
  endpoint (gateway *refusal* stays fs-only by decision: SwarmClient
  endpoints are always explicit, so the silent-fallback risk it guards
  against doesn't exist at this tier).
  Convenience methods reach straight down to `SwarmClient`, skipping the middle
  layer when it adds nothing — but the fs object stays the single enforcement
  point for stamp/gateway/verification policy. No swarmfs CLI for stamps,
  uploads or feeds: that's swarm-cli's job (scope boundary, deliberate). The
  one console script, `swarmfs mount`, exists because a mount is a *process*,
  not a library call — see "Standalone FUSE mount" below.
- **Exception taxonomy** (`swarmfs/exceptions.py`, exported from the package
  root): `SwarmError(OSError)` is the base for everything node/network —
  OSError so fsspec's and our own `except OSError` seams keep working.
  `BeeAPIError(SwarmError)` carries `.status`/`.url`/`.detail`;
  `BeePermissionError(BeeAPIError, PermissionError)` for 401/403 (gateway
  trust-detection catches it as before); 402 raises `StampError` — one type
  for "no usable stamp" whether caught locally by StampManager or as a node
  402. 404 stays builtin `FileNotFoundError` (fsspec semantics depend on it).
  `StampError` now lives in exceptions.py, re-exported from `swarmfs.stamps`.

## Stamp lifecycle: renewal (decided, implemented 2026-07-29)

Purchase was never the whole story — a batch expires and takes its content with
it. The lifecycle now lives in the same two tiers as everything else: raw
endpoints in `_client.py` (`stamp_topup`, `stamp_dilute`, `wallet`; sync twins
generated, lockstep enforced by `test_facade_mirrors_async_surface`), policy in
`stamps.py`. No Bee change was needed — unlike the listing gap, both PATCH
endpoints already exist.

- **Plan/apply pairs, mirroring `plan`/`buy`.** `plan_topup` (extend BY
  `ttl_secs`, TO `total_ttl_secs`, or for at most `budget_bzz` — the three
  questions publishers actually ask) + `topup`; `plan_dilute` + `dilute`. Plans
  are pure questions that spend nothing; only the verbs move money. Doctrine
  unchanged: swarmfs never spends implicitly, and after a transaction every
  failure path names the batch **and** the tx, or a paid-for operation becomes
  unverifiable. `topup` also refuses up front when the wallet can't cover the
  cost — the same fail-early stance as validating a stamp before an upload.
- **Facts learned live** (Bee 2.8.1, pinned by tests — the numbers are in
  `tests/test_stamps.py`, so don't "simplify" the arithmetic away):
  - A topup is **additive**: the applied `amount` delta equals exactly what was
    paid. Verified twice on one batch (+1 xBZZ → +16.08 d; +6 h → +0.25 d).
  - **`amount` is never a source of truth for remaining life** — two live
    findings, both caught by integration assertions failing. (1) It describes
    lifetime from `blockNumber`, elapsed part included: 27.78 d implied vs
    24.0 d reported on a 3.79-d-old batch. (2) It is the *local issuer's*
    bookkeeping, which bee's `HandleTopUp` increments in memory without
    persisting (`pkg/postage/service.go:186`); hours after two confirmed
    topups it had reverted to the creation value while `batchTTL` still
    reflected both. So no inequality between `amount` and `batchTTL` holds —
    the integration test asserts none, deliberately. `batchTTL` (from the
    batchstore, `estimateBatchTTLFromID`) is authoritative. This also forced
    `topup()` to accept a `batchTTL` jump as proof of application, not just an
    `amount` increase, or a paid-for topup would hang until timeout.
  - The node **indexes a topup ~40 s after the tx returns** (41.8 s measured),
    so an immediate read shows the old amount while the wallet is already
    debited — indistinguishable from a silent failure. `_await_applied` polls.
  - **The price drifts** (68657 → 68699 in a day), so any quoted TTL is an
    estimate; monitor `batchTTL` rather than trusting purchase-time maths.
  - **Dilution is paid for in TTL** (~halved per depth step) and only raises
    depth, so on a nearly-full *immutable* batch it must precede a topup.
    `plan_topup().warning` encodes that ordering instead of documenting it.
  - **An expired batch cannot be revived**: the node drops it, and a topup
    against it fails. Renewal is prevention, not repair.
  - **Bucket overflow does not destroy a batch** (corrected from Bee's own
    source, `pkg/postage/stampissuer.go:186` + `pkg/api/bzz.go:219`, after we
    had it wrong in comments and docs): a chunk hashing into a full bucket is
    refused on an **immutable** batch — `ErrBucketFull` → HTTP 402 "batch is
    overissued" — so the *upload* fails while the batch and everything it has
    already stamped survive, still paid for. Recovery is a dilution: depth+1
    doubles every bucket and the counters are preserved, so the retry
    succeeds and (addressing being deterministic) yields the same root. On a
    **mutable** batch the counter resets and the stamp index is reused,
    silently invalidating the chunk stamped there before — immutability buys
    a loud failure instead of a quiet one.
  - **Depth sizing is now derived, not folklore** (implemented; the three
    hardcoded tiers are gone). A batch is filled by *stamped* chunks, so
    `stamped_chunks()` counts them from bee's own appendix-F erasure tables
    (`pkg/file/redundancy/level.go`, ported verbatim) — leaves, per-level
    parity, intermediates and dispersed root replicas — and `suggest_depth`
    then solves the balls-into-buckets bound to an explicit `risk`
    (`DEFAULT_RISK = 1%`). Both `redundancy` and `encrypted` change the
    answer: inflation is 1.08/1.20/1.32/3.45 plain for MEDIUM/STRONG/INSANE/
    PARANOID and higher encrypted, up to **1.7× more at PARANOID** — an
    earlier claim here that encryption was ~1% was wrong (it came from
    misreading which table `maxParity` uses; bee's `New()` takes it from the
    *plain* table even for encrypted uploads, redundancy.go:47-55).
  - **Better still, sizing can be exact.** `depth_for_addresses()` builds the
    real bucket histogram from known chunk addresses — `bucket_histogram()`
    reproduces bee's `toBucket` exactly (`BigEndian.Uint32(addr[:4]) >> 16`,
    stampissuer.go:384) — so a plain upload gets a 0%-risk depth from
    `split()` output, and only node-generated parity stays probabilistic
    (pass it as `extra_chunks`). Worth it: 2 MB of random data sizes to depth
    17 exactly where the byte estimate says 18, i.e. half the cost. The live
    demo batch made the same point in reverse — the estimate called depth 18
    a 34% risk for content whose true histogram fit it exactly.
    `StampManager.buckets()` (`GET /stamps/{id}/buckets`, 65536 counters)
    gives the same truth for a batch you already own.
  - **The shallowest sellable depth is 17.** Verified live: `POST /stamps/1/16`
    is rejected with `{"field": "depth", "error": "want min:17"}`. Careful with
    the name across libraries: swarm-bee/bee-js call the *bucket depth*
    `MIN_DEPTH` (16) and require `depth > MIN_DEPTH` — the same rule, stated
    the other way round. A first draft of this note called their constant a
    bug; it is not, and the mistaken claim nearly became a public issue on
    their tracker. Read the enforcement, not the constant.
  - **Re-stamping a chunk already stamped by the same batch is free.**
    `stamper.Stamp` looks up `StampItem{BatchID, chunkAddress}` and, when it
    exists, refreshes the timestamp and reuses the stored batch index without
    calling `increment` (stamper.go:47-58) — so uploading identical content
    twice on one batch consumes no extra bucket slots, and address-keyed
    dedup in `split()` matches what the node will actually stamp.
- **Live tests are opt-in by cost**: the inspection/planning integration test
  spends nothing (runs on `SWARMFS_TEST_BEE` alone); the one test that really
  tops up is gated on `SWARMFS_TEST_SPEND=<xBZZ budget>` — an explicit amount
  doubling as consent.
- **Scope boundary holds**: monitoring/CLI/expiry policy and the
  batch↔publication mapping belong to callers (swarmlite), not here. swarmfs
  offers `list_batches()` + `StampInfo.problem(min_ttl)` as the primitive and
  stops there — still no stamp CLI in swarmfs, by decision (the only console
  script is `swarmfs mount`).

## Standalone FUSE mount (decided, implemented 2026-09-11)

`swarmfs/fuse.py` + `swarmfs/cli.py`: `swarmfs mount <url> <mountpoint>` /
`swarmfs.fuse.mount()`, fsspec's generic `FUSEr` subclassed, not replaced.
Decisions:

- **Read-only by default, enforced twice** (kernel `ro` flag + EROFS from
  every mutating op). `bzz://` is immutable by construction; `bzzf://`
  mounts are a *live view* that follows the feed (`feed_ttl`).
- **Writable on request** (`rw=True` / `--rw`, implemented 2026-09-11):
  `WritableSwarmFUSEr` replaces fsspec's FUSEr write path (which `seek()`s
  a write-mode buffered file and never worked for any fsspec backend).
  Writes buffer per open file (spooled) and commit as one `fs.open(path,
  "wb")` on **flush/fsync, not release** — measured: FUSE delivers `release`
  asynchronously after `close(2)` returns, so a commit there is invisible
  to the closing process and its errors are lost; `flush` is synchronous
  with close and its error is close's return. A refused commit keeps the
  buffer pending for retry. A *created* file is not dirty until written
  (0.11.1): the shell's `> file` is open, dup2, close(fd), write, close(1),
  and the kernel flushes on both closes — committing on the first produced
  an empty object and then the real one (measured live on ontodag-fs: two
  objects, one label). In-flight files and `mkdir`'d (phantom)
  directories are answered from the mounter's tables until content lands
  (Mantaray has neither half-written files nor empty directories).
  Directory rename = per-file `cp_file`+`rm_file` in one transaction
  (fsspec's recursive `mv` breaks on implicit directories). `chmod`/
  `chown`/`utimens` accepted and ignored. Stamp resolved before mounting.
  `bzz://` prints the new root at unmount; `bzzf://` publishes per commit.
  Live-verified on Bee 2.8.2 from the shell (cp/rm/mv/mkdir → remounted
  the printed root: exactly the edited tree).
- **Fail in the terminal, not in the mount**: the path is resolved with
  `fs.info` before `FUSE()` is called, so a bad ref / unreachable node /
  refused gateway raises swarmfs's normal message; the CLI prints one line
  and exits 1.
- **Attributes**: `0444`/`0555`, real uid/gid, sizes from `info`, and the
  mount time as a constant timestamp (fsspec's `time.time()`-per-`getattr`
  makes immutable content look like it changes). `kernel_cache` for
  `bzz://` only. Errors are mapped to errno in every op — fusepy cannot
  handle `SwarmError`'s `errno=None` (its handler does `e.errno > 0`).
- **Requires libfuse 2** via fusepy (`fuse` extra) — the caveat is in the
  README and User Guide; the module imports cleanly without it so the CLI
  can still explain what to install.
- **Reusable by other backends** (0.10.1): `mount(fs=<any fsspec fs>)`
  applies the same policy to a foreign filesystem — ontodag-fs's
  `odag-fs mount` goes through it, which replaced fsspec's raw wrapper
  there after a live comparison showed the raw one reporting `0777`, a
  timestamp that changes between two `stat`s, and "Invalid argument" plus
  a traceback for every refused write. `kernel_cache` only for plain
  `bzz://`. A pitfall found on the way: `fsspec.fuse.run(foreground=False)`
  passes ``foreground=False`` to fusepy, and libfuse then **forks and
  `_exit`s the parent** — the calling process dies silently with status 0.
  `swarmfs.fuse.mount` always keeps fusepy in the foreground and threads
  itself.
- **Live fact (2026-09-11)**: `api.gateway.ethswarm.org/health` returns
  `text/plain` `OK` from its Express proxy, not Bee's JSON; `health()` now
  treats any 2xx as healthy. Found by the roadmap's gateway check.
- Tests: `pytest -m fuse` for the three kernel-mount tests (skip naming the
  missing piece when FUSE is unavailable; CI installs libfuse2).

## ACT-protected content (decided, implemented 2026-09-11)

`swarmfs/act.py` + threading through client/commit/fs. Everything below was
measured live against Bee 2.8.2 (curl first, then pinned by
`test_act_roundtrip_live` and the FakeClient's emulation); several points
contradict the folk description "ACT uploads encrypted data":

- **An ACT reference is the real reference encrypted with the access key.**
  Same length (64 hex; 128 when the upload was also `swarm-encrypt`),
  opaque, indistinguishable from a plain reference. Bee decrypts it
  server-side using *the node's own private key* (publisher or grantee) —
  so ACT works only through your own node; gateways are refused outright.
- **Read headers**: `swarm-act: true`, `swarm-act-history-address`,
  `swarm-act-publisher` (compressed public key, **mandatory even for the
  publisher** — omit it: 404), optional `swarm-act-timestamp` (a past
  timestamp still resolved on a single-entry history). Without headers: 404
  — invisible, not forbidden. A well-formed key that is not a curve point:
  400 "invalid public key" (`BeeAPIError`, not `FileNotFoundError`).
- **Only the root is wrapped.** The manifest node behind an ACT ref has
  `refBytesSize` 32/64 children that resolve *without* headers (200), and a
  plain ref fetched *with* ACT headers is a 404. Hence the design: the fs
  registers **roots** (URL roots in `_split_ref`, feed heads in
  `_resolve_path`, commit results, public `read_reference` refs) and
  `ActReader` adds headers for those only. Every root on an ACT-configured
  instance is treated as protected (no mixing plain and protected roots on
  one instance — a plain root would 404).
- **Plain ACT is not confidentiality**: the underlying reference is the
  `ETag` of a protected read and `GET /bytes/<etag>` serves plaintext with
  no headers; chunks are plaintext on every storing node. So `act=True`
  ⇒ `encrypt=True` unless the caller passes `encrypt=False` (warned).
  `encrypt`'s constructor default is now `None` (= `act`).
- **History**: the first protected upload creates one (response header
  `Swarm-Act-History-Address`); passing it back reuses it and returns the
  same value; a grantee list (`POST /grantee`) has its own history that
  uploads can target; `PATCH /grantee/{ref}` returns *new* ref + history
  (both advance) and Bee refuses two patches within one second. Losing
  the history loses the content — swarmfs keeps it on `fs.act_history`
  and `CommitResult.act_history`, persists nothing, and says so.
- **Commit engine**: children upload as before; the root goes through a
  `root_saver` (new optional parameter of `mantaray.save`) that posts with
  `act=True, act_history=...` and records the returned history. Patching a
  protected lineage loads the origin root with headers (needs publisher).
  Refused: `local_store` (not content addresses), `verify` (an ACT ref is
  not an address to check against).
- **Client tier**: `act: Act | None` on `bytes_get/bytes_size/bytes_iter/
  bzz_get`; `act`/`act_history` on `bytes_post/bzz_post`, which then
  return `ActUpload(reference, history)` (documented type change, like
  `detail=`); `addresses`, `grantee_create/get/patch`. `bytes_size` under
  ACT uses HEAD with headers (Content-Length is the plaintext size), since
  an ACT ref has no chunk to read a span from.
- **Test keys must be real curve points**: the first live run used
  `02cdcd…` as a "wrong publisher" and got 400, not 404.

## `modified()` (decided, implemented)

`AbstractFileSystem.modified()` raises `NotImplementedError` by default;
DuckDB's fsspec bridge calls it unconditionally, so `read_parquet` over a
registered swarmfs filesystem failed outright until this was overridden.
`SwarmFileSystem.modified(path)` checks the path exists (like `info`) and
returns a fixed constant (the epoch) — the honest answer, since `bzz://`
content is content-addressed and immutable at a fixed reference: there is no
real last-modified time to report, and a constant can never spuriously
invalidate a downstream cache. `bzz://` keeps that answer. `bzzf://` no longer does
(2026-09-22): `SwarmFeedFileSystem.modified()` returns the **feed update's
publication time**, parsed from the SOC payload (`FeedUpdate.timestamp`,
which `feeds.py` previously parsed and discarded) — a feed does move, and
DuckDB/table readers cache by mtime. An `at_root=` view keeps the epoch
constant: a frozen root never changes.

## Base class and async

Subclass `fsspec.asyn.AsyncFileSystem` (the s3fs/gcsfs pattern) over `aiohttp`. fsspec
generates the sync interface automatically. Range requests: Bee supports HTTP Range on
downloads — implement `_fetch_range` so fsspec block caching / readahead work, which is what
makes Parquet predicate pushdown and zarr chunk reads viable.

## v2 feed semantics (decided, implemented)

- **Path model**: `bzzf://<owner>/<topic>/path` — owner is a 40-hex ethereum address
  (0x-prefix tolerated), topic is a human string (keccak256'd, bee-js
  `Topic.fromString` convention) or a raw 64-hex topic. ENS owners deferred.
- **Read** needs no keys: Bee's server-side sequence lookup (`GET /feeds`, headers only
  via `Swarm-Only-Root-Chunk`) finds the current index; we fetch the SOC chunk at that
  index ourselves and parse the payload — handling bee-js's `timestamp‖ref` format, a
  bare ref, and the wrapped-root-chunk format (via our BMT hasher).
- **Write** reuses the v1 commit machinery unchanged — a feed is just another lineage
  whose head advances — plus an `_after_commit` hook that publishes a client-side-signed
  SOC feed update (bee-js `timestamp‖ref` format, same postage batch as the commit).
  Requires `signer=<private key hex>` in storage_options and the optional `feeds` extra
  (coincurve since 0.13, eth-keys before; `eth-hash` moved to core deps in 0.9). Missing/mismatched
  signers fail at *staging* time, before anything uploads.
- **`swarmfs/bmt.py`**: BMT chunk addressing in pure Python — required for SOC signing
  (the signature covers the wrapped chunk's address), validated against the real
  references in the captured manifest fixture, and the primitive for the future opt-in
  chunk-verification mode.
- **Freshness/concurrency**: feed resolution is TTL-cached per instance (`feed_ttl`,
  default 15 s); own commits refresh it immediately; other writers' updates are adopted
  when seen (roots this instance committed are never rolled back by a stale lookup).
  Feeds are last-write-wins — documented, not papered over.
- **Listings stay in feed coordinates** (`<owner>/<topic>/…`), preserving the stable-URL
  illusion instead of leaking resolved root hashes.

## Distributed writes (primitives implemented 2026-09-22; design in
docs/distributed-writes.md)

- **Cross-process writes compose through references, not through shared
  staging.** Workers `put_blob` → reference; the driver `link`s references
  into one lineage and commits once. `StagedLink` sits beside `StagedWrite`;
  the commit engine uploads writes and passes links through. Same lineage,
  transaction, refBytesSize and ACT rules as written files.
- **`put_blob` takes no `content_type`** (the design said it would).
  `POST /bytes` stores raw chunks; Swarm keeps no metadata for them —
  `Content-Type`/`Filename` are *manifest* metadata, so they are set when
  the reference is linked (guessed from the path, or `metadata=`). It is
  refused on an ACT instance: a bare blob is not a root to wrap, and such
  an instance treats every root as protected, so a plain reference read
  back through it would 404.
- **Everything about a link fails at staging, before any upload.** A
  refBytesSize mismatch, an unparseable reference, a bzzf lineage without
  a matching signer — all raise from `fs.link` itself (the signer check
  falls out of `SwarmFeedFileSystem._stage_write`, unchanged). The one
  thing `link` deliberately does *not* check is that the reference
  resolves: that would cost a round trip and would be wrong anyway while
  a local-first worker is still syncing.
- **An encrypted lineage needs encrypted blobs.** `encrypt=True` makes
  every reference 128-hex, so the *workers* must carry the same policy;
  a 64-hex blob linked into it is refused with the "a lineage cannot mix"
  error. The same is true in reverse. Worth saying out loud because the
  worker and the driver are configured separately.
- **Linked references are foreign** under `local_store=` (not persisted,
  not pushed) — the uploader owns its blob's network residency, so a
  local-first worker must `sync()` before its reference is linked. The
  `swarmfs.dask` helper enforces this; a caller using the primitives
  directly is told in the docstring.
- **A dataset's lifetime is the shortest batchTTL among the batches that
  stamped its parts.** With one node per cluster this is one batch; with
  several, the helper reports the (node, batch) set and renewal stays with
  the caller — swarmfs never chases foreign batches.
- **The generic dask path (`dd.to_parquet` → `open("wb")` on workers) yields
  N roots.** Documented, not hidden (User Guide, "Writing a dataset from
  many workers"); `swarmfs.dask.to_parquet` is the supported route. A
  `stage_only=` option to make the generic path record links is a possible
  later addition, not a promise.
- **`swarmfs.dask` (implemented 2026-09-22)**: workers write their
  partition to Parquet in memory → `put_blob`; the driver `link`s every
  reference in one transaction → one commit, one root, one feed update.
  Decisions made while building it:
  - **Workers rebuild the filesystem from `storage_options`**, so nothing
    unpicklable crosses the boundary and `scheduler="processes"` /
    `distributed` work — the whole reason the helper exists. Live-proved
    in real processes (`test_dask_helper_live`).
  - **`signer` is withheld from workers** (`DRIVER_ONLY_OPTIONS`): only
    the driver publishes the feed, so the owner's private key has no
    business on a worker.
  - **The driver validates the stamp before the graph runs** — one
    fail-early check beats N workers discovering the same dead batch.
  - **`fs.resolve_stamp()` was added for this**: a dataset's lifetime is
    the shortest `batchTTL` among the batches that stamped its parts, and
    only the uploading process knows which batch it spent, so the worker
    reports `(node, batch)` back in `DatasetWrite.batches`.
  - **`write_metadata_file=True` raises `NotImplementedError`**, loudly
    rather than silently skipping: a real `_metadata` footer must
    aggregate every partition's Parquet metadata across processes, which
    nothing carries back yet. Directory reads work regardless.
  - `to_zarr` stays unbuilt until something asks (the shape is the same).
- **Pinned views** (implemented 2026-09-22): `bzzf` with `at_root=`/`at=`
  resolves the stable URL against a fixed root — read-only, no path
  rewriting, works for every fsspec consumer. This is how a table layer
  gets reproducible reads of mutable locations. A pinned feed resolves
  once and its cache entry never expires; writes raise `FeedError` from
  staging, even when the instance holds the signer (the pin forbids it,
  not the key).
- **`at=` is resolved client-side, because Bee's `?at=` does nothing for
  sequence feeds.** Measured live on 2026-09-22 (Bee 2.8.2): `GET
  /feeds/<owner>/<topic>?type=sequence&at=<t>` answers with the head index
  for every `t`, including one *before* the first update — so trusting it
  would have silently served the latest content as "the past". Feed update
  addresses need no lookup (`keccak256(keccak256(topic‖index) ‖ owner)`),
  so `FeedOps.at()` binary-searches `/chunks` on the payload timestamps:
  O(log n) fetches, one assumption (a sequence feed's timestamps don't go
  backwards), and a loud `FeedError` for payload formats that carry no
  timestamp.
- **Metadata keys**: swarmfs emits `Content-Type`/`Filename` only and passes
  `metadata=` through; consumers namespace their keys (`brash.*`,
  `swarmlite.*`). Closed the roadmap's open decision.

## Prior art: ipfsspec (study, don't copy wholesale)

`ipfsspec` (IPFS backend in the official fsspec org) is the closest existing analog and
confirms our core choices: it subclasses `fsspec.asyn.AsyncFileSystem`, implements
`_cat_file`/`_ls`/etc. over an HTTP gateway, and registers `ipfs://` via entry points —
exactly our pattern. Two instructive contrasts:

1. It has stayed read-only, partly because writing to IPFS is awkward. Feeds + postage
   stamps give us a genuinely writable `bzzf://` — we can *exceed* the IPFS analog, not
   just match it.
2. Its one big unfinished piece is UnixFS HAMT support (sharded large-directory listing)
   — the direct analog of our Mantaray codec. This independently confirms that the
   manifest/trie codec is the load-bearing, bug-prone part: tests first, never mock the
   trie format.

Before designing the v1 commit engine, also look at `ipfspy` (Algovera) — rougher, but it
has a local-node write path. One ipfsspec pattern we deliberately do NOT adopt: public
gateway selection/fallback (see next section).

## Gateways, light nodes, and content verification (decided, implemented)

- **Endpoint resolution order**, consistent across the codebase (same shape as
  ipfsspec's convention): explicit `storage_options` (`api_url`) → an injected client's
  endpoint → `BEE_API_URL` environment variable → default `http://localhost:1633`.
- **Design stance: encourage running a light node, discourage gateways** — encoded in
  the software. First contact (`_setup`, once per instance) pings `/health`: an
  unreachable endpoint fails with an error pointing at light-node setup, never a silent
  gateway fallback. Trust detection: localhost is trusted; elsewhere the node-owner API
  (`/stamps`) is probed — blocked means "gateway", refused unless `allow_gateway=True`.
- **Content verification** (`swarmfs/join.py`): a verifying joiner walks the Swarm hash
  tree over `/chunks`, BMT-checking every chunk against the reference it was fetched by;
  range reads descend only the subtrees they need, so Parquet/zarr access stays viable.
  Manifest walks verify too (the listing loader routes through the same reader), and
  bzzf feed updates get full SOC verification (address + owner-signature recovery).
  `verify=None` (default) auto-resolves: **on for gateways, off for a trusted node**;
  either can be forced. Facts learned live: the BMT address covers the stored span
  as-is (erasure-coding level bits included), and intermediate chunks carry parity refs
  after the `ceil(span/unit)` data refs — traversal takes only the data refs. Bare-ref
  reads (`/bzz` index-document resolution) are refused under verification — they resolve
  server-side and cannot be checked.

## What falls out for free (validate these as acceptance demos)

- `fs.get_mapper("bzz://ref/store")` → MutableMapping → **zarr on Swarm**. This is the
  flagship demo for the data audience.
- `simplecache::bzz://ref/big.parquet` → local caching via fsspec URL chaining, zero code.
- Entry-point registration → every fsspec consumer understands `bzz://` after `pip install`.

## Constraints / environment

- Assume a local Bee node at `http://localhost:1633` by default; configurable per the
  resolution order above. Gateway reads (read-only, no stamp) may exist for the
  "no node of my own" crowd, but only as an explicit opt-in — the answer we lead with is
  "run a light node" (see the gateways section above).
- Target modern Python (3.11+ — floor raised from the original 3.10+ once CI showed
  `zarr>=3`, a test dependency, has no release supporting 3.10; see Packaging & CI).
  Keep runtime deps lean: `fsspec`, `aiohttp`, and (since 0.9) `eth-hash[pycryptodome]` —
  keccak turned out to be load-bearing far beyond feeds (verification, splitter,
  local-first addressing), and gating it behind the `feeds` extra crashed plain installs
  on first gateway read. The `feeds` extra is now exactly coincurve (0.13; it was `eth-keys`):
  feed signing only. Signature verification needs no extra since 0.13 —
  `swarmfs/signer.py` recovers in pure Python when coincurve is absent (no secret
  involved) and never signs without it.
  Everything else (numpy/zarr/pandas) is test/dev-only and optional.
- Peter's context: comfortable with content-addressed tries over chunks (cf. his OntoDAG
  `recordstore` work). Don't over-explain Swarm internals; do surface API-shape decisions.

## Packaging & CI (decided, implemented)

- **Version**: `0.16.0` (2026-12-25: `signer.is_canonical`, True for the one
  spelling of a signature that `Signer` writes; `recover` and `verify` read
  three more, so a caller whose hashes cover a signature can now refuse the
  rest. Asked for by ucomm). `0.15.0` (2026-10-15: every local-first push names its
  redundancy level, `redundancy_for` — 1 for a one-chunk blob, which keeps
  its reference and gets Bee's two copies, 0 above — so a blob over 4 KB can
  be pushed at all; ontodag's question 47). `0.12.0`–`0.14.0`: see
  CHANGELOG.md. `0.11.1` (2026-09-11: created files dirty only once written — the
  shell-redirect double-commit). `0.11.0` (2026-09-11: the writable FUSE mount — `--rw`, commit on
  close, phantom directories, stamp pre-flight; live-verified from the shell).
  `0.10.1` (2026-09-11: `mount(fs=)` accepts any fsspec filesystem so
  ontodag-fs can reuse the read-only FUSE policy; `fsname=`). `0.10.0` (2026-09-11: the standalone read-only FUSE mount —
  `swarmfs mount`, the package's first console script — and ACT-protected
  content, both live-validated against Bee 2.8.2; plus the gateway `/health`
  plain-text fix. `0.9.0` was encrypted storage and recall — files AND directories, feeds over 128-hex roots, all live-validated; keccak moved into base deps and [feeds] became signing-only; feeds reference section; bytes_size over encrypted refs via ranged GET. `0.8.0` was public raw-reference reads: `fs.read_reference`/`fs.reference_size`, grown for ontodag-fs which was reaching into the private `_read_reference`; `0.7.1` was docs: the test-pinned REFERENCE.md + v3 README/User Guide catch-up; `0.7.0` was L3+L4: the fs's own write path goes local-first —
  `SwarmFileSystem(local_store=..., redundancy=0)`, `LocalFirstCommitEngine`,
  local-first reads for known refs (offline read-your-writes), bzzf
  publish-after-confirmation, `scrub()`, `StoreStatus.batch_expiries` — plus
  the fsspec<2024.3.0 transaction-exit crash fix, with old-fsspec
  compatibility now enforced by a CI job pinning `fsspec==2024.2.0`).
  Earlier: `0.6.0` (localstore retention primitives: `rebase_root`
  — the app-assisted squash, with the `rebased` journal event now in the
  format spec — plus `gc_orphans`, `has_root`/`latest_root`, and the
  `durability=` commit-boundary fsync batching. recordstore 0.18.0's
  `squash_history` depends on exactly this release). Earlier: `0.5.0`
  the local-first store (localstore + localsync, L0–L2); `0.4.0` derived
  batch sizing + the topup-detection fix; `0.3.0` the stamp lifecycle;
  `0.2.0` local addressing; `0.1.0` the first real one. Live in both `pyproject.toml` and `swarmfs/__init__.py` —
  keep these two in sync on every bump. `.devN`/pre-release suffixes are
  excluded from `pip install` by default; a plain version with the "Alpha"
  classifier is the intended shape — the classifier signals maturity, the
  version string doesn't need to.
- **CI**: `.github/workflows/tests.yml` runs the offline suite across Python
  3.11–3.12 on push/PR (integration tests self-skip without
  `SWARMFS_TEST_BEE`, so no live Bee node is needed in CI), plus a `package`
  job that builds both artifacts, runs `twine check`, and asserts the sdist
  contains `LICENSE` and never contains `.claude/` — a direct regression
  guard for the packaging leak caught before the `0.1.0` release (see the
  git history around the `LICENSE`/packaging-fixes commit).
- **Docs before publishing** (Peter's standing rule, all repos): a release
  starts with a docs sweep, not ends with one — README status/features,
  User Guide, `docs/REFERENCE.md` (its "version this file describes" line
  is test-pinned to pyproject, so a bump without the sweep fails the
  suite), roadmap, this file's version narrative, CHANGELOG where one
  exists, and the shared onboarding guide.
- **Publish**: `.github/workflows/publish.yml` triggers on pushing a `v*` tag
  (uniform across the stack; it no longer waits for a GitHub Release), re-runs
  tests, builds, and publishes via PyPI trusted publishing (OIDC — no stored
  API token) from the `pypi` environment. So a release is: bump both version
  strings → commit → `git tag vX.Y.Z && git push origin vX.Y.Z`. The one-time
  manual step (register `petfold/swarmfs`, workflow `publish.yml`, environment
  `pypi` at https://pypi.org/manage/account/publishing/) is **done** — 0.1.0
  and 0.2.0 published through it.

## Phase plan

See `ROADMAP.md`. Short version:
- **v0** read-only `bzz://`: client + Mantaray parse + range reads. Enough for pandas/dask.
- **v1** stamps + immutable writes via the transactional commit engine.
- **v2** `bzzf://` feed-mounted mutability.
- **v3 (shipped L0–L4, 2026-08-04)** `swarmfs.localstore`/`localsync` — local-first blob
  store (pinned-until-confirmed invariant, durability ladder, p2p-native confirmation,
  push/sync; design: `docs/localstore-design.md`, format: `docs/localstore-format.md`).
  recordstore adopted it (its 0.17/0.18); swarmfs's own write path too:
  `SwarmFileSystem(local_store=..., redundancy=0)` commits offline via
  `LocalFirstCommitEngine`, `fs.sync()` is the barrier, bzzf feeds publish only after
  network confirmation, and reads are local-first for known refs (offline
  read-your-writes incl. `ls` and ranges; foreign refs still read through the node).
- **Standalone FUSE mount (shipped 2026-09-11)** `swarmfs mount` / `swarmfs.fuse` —
  read-only, fsspec's FUSEr subclassed; see the section above.
- **ACT-protected content (shipped 2026-09-11)** `act=True` / `act_history=` —
  see the section above; the roadmap's "pass the headers through" turned into
  root-only registration once the contract was measured.
- **later** redundancy level as write kwarg, gateway fallback, a writable
  FUSE mount, wire up the server-side listing endpoint when it lands.

## Working agreements for Claude Code

- Update this file and `ROADMAP.md` when a decision changes. They outlive any chat.
- Tests first for the Mantaray codec — it's the load-bearing, bug-prone part. Build against
  known fixtures (upload a small collection to a real Bee node, capture the reference, assert
  the codec's parse matches). Don't mock away the trie format; that's where the bugs hide.
- Keep the capability-detection seam clean: listing/mutation go through an internal interface
  with two implementations (client-side, server-side) so the server path drops in later.
- Prefer real integration tests against a local Bee over heavy mocking, but keep a fast unit
  layer that runs without a node (fixture-based).
- **The three further-gated live tests, and how to satisfy them** (README
  has the table): `SWARMFS_TEST_SPEND=<xBZZ>` for the real topup — the
  amount is the consent; `SWARMFS_TEST_REF` for read-only runs without a
  stamp; and `SWARMFS_TEST_WITNESS=<url>` for the witnessed-confirmation
  test, which needs a genuinely **second** node. Two ways, both verified
  2026-09-22: a public gateway (`https://api.gateway.ethswarm.org` —
  passes in ~2 s) or a self-hosted download-only Bee via
  `scripts/witness-node.sh` (`swap-enable: false` = ultra-light: no
  funding, no chequebook, no stamp — measured: ready ~12 min after a
  fresh start, since it first syncs postage state from the batch
  snapshot to the chain tip; a warm restart from the same data-dir is
  ~15 s, so the directory is worth keeping — and the test passed in 23 s
  with **one** connected peer, which is all a retrieval needs).
  Readiness is `/topology` answering 200 — `/health` says `ok` while the
  node is still syncing and cannot serve. The data-dir's key is
  encrypted with the password that created it, so the script never
  rewrites an existing config: a mismatch dies with "configure signer:
  swarm key: invalid password". A gateway is sound here because the
  witness is untrusted by construction — it only answers `GET /bytes` and
  the caller hashes every byte against the reference, so a dishonest
  witness can only cause a false negative. A reverse **proxy** in front of
  the uploading node is *not* a witness: it serves the uploader's own copy
  and the test would pass proving nothing. Falsified rather than assumed:
  pointed at a dead endpoint the test fails with `TimeoutError` after
  240 s, so a pass really does mean the witness fetched.

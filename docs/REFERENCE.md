# swarmfs Reference

Compact, definition-first, no narrative. The tutorial lives in the
[User Guide](USER_GUIDE.md); the quick tour in the [README](../README.md);
decisions and live-measured Bee facts in [CLAUDE.md](../CLAUDE.md); the
local-first design in [localstore-design.md](localstore-design.md) and its
**normative on-disk format** in [localstore-format.md](localstore-format.md).
Tables here are pinned against the code by `tests/test_reference.py` — if a
name or parameter in this file and the code disagree, the suite fails.

Package version this file describes: `0.15.0`.

## 1. Vocabulary

| term | definition |
|---|---|
| reference / ref | 64-hex Swarm BMT address of content (128-hex when encrypted). The address is the *result* of a write. |
| manifest | Mantaray trie mapping paths to content refs; a directory tree behind one root ref. |
| lineage | The chain of roots produced by commits from one origin; `fs.latest(ref)` follows it. |
| `bzz://` | Immutable protocol: `bzz://<ref>/path`. Every commit yields a new root; old roots are snapshots. |
| `bzzf://` | Feed-mounted mutable protocol: `bzzf://<owner>/<topic>/path` — stable URL, owner-signed updates. |
| postage batch / stamp | Prepaid storage rights; every upload needs one. Expiry takes the content with it. |
| local-first | Commits land in a local store directory; a background syncer pushes to Swarm and confirms. |
| durability rung | `committed` (local disk) → `pushed` (on the node) → `confirmed` (provably on the network). |
| pinned / evictable | Unconfirmed blobs never evict; confirmed ones may, healing by verified re-fetch. |
| journal | The store directory's append-only JSONL event log — the single source of truth (see the format doc). |
| witness | Optional independent read-only endpoint for confirmation fetches — for a distrusted own node only. |

## 2. Install

| command | gives |
|---|---|
| `pip install swarmfs` | `bzz://`, local-first, chunk verification, offline BMT addressing, encryption — runtime deps: `fsspec`, `aiohttp`, `eth-hash[pycryptodome]` (keccak moved into base in 0.9; before that a plain install crashed on first verified/gateway read) |
| `pip install "swarmfs[feeds]"` | feed **signing** (`bzzf://` writes): coincurve, i.e. libsecp256k1. Reading feeds and *verifying* their signatures work from the base install (recovery falls back to pure Python, which handles no secret) |
| `pip install "swarmfs[fuse]"` | the `swarmfs mount` command / `swarmfs.fuse` (fusepy); also needs a system libfuse **2** (`libfuse2`/`libfuse2t64`, macFUSE) |

## 3. Exports

Everything importable from `swarmfs` (exactly `__all__`, minus
`__version__`):

| name | one line |
|---|---|
| `SwarmFileSystem` | the fsspec filesystem: `bzz://` reads, transactional writes, local-first mode |
| `SwarmFeedFileSystem` | `bzzf://`: feed-mounted mutable view |
| `SwarmFile` | file object with range reads (block caching / readahead) |
| `SwarmClient` | async client tier: direct Bee endpoints, no filesystem semantics |
| `SyncSwarmClient` | blocking twin of `SwarmClient`, same methods |
| `SwarmError` | base for node/network errors (an `OSError`) |
| `BeeAPIError` | HTTP error from Bee with `.status`/`.url`/`.detail` |
| `BeePermissionError` | 401/403 — gateway blocking the node-owner API |
| `StampError` | no usable postage stamp (local validation or node 402) |
| `split` | chunk a payload the way Bee does: `(root, chunks)` offline |
| `content_address` | the Swarm reference of `data`, computed offline (BMT, erasure coding off) |
| `redundancy_for` | the redundancy level to upload a blob of `size` bytes with so the node's reference is `content_address`'s: 1 while it fits one chunk, 0 above |

## 4. `SwarmFileSystem`

Storage options (constructor / `fsspec.filesystem("bzz", ...)`):

| option | default | meaning |
|---|---|---|
| `api_url` | `$BEE_API_URL` → `http://localhost:1633` | the Bee endpoint |
| `stamp` | None (= `"auto"` at commit) | batch id, or auto-pick the usable batch with longest TTL |
| `pin` | False | ask the node to pin uploads |
| `redundancy` | 2 | erasure-coding level 0–4; **0 or unset with `local_store`**, which names each upload's level itself (`redundancy_for`) |
| `encrypt` | None (= `act`) | node-side encryption for every write (files and manifest nodes); refs become 128-hex (address + key). A lineage never mixes; incompatible with `local_store` and refused by `verify`. Defaults to on under ACT |
| `act` | False | protect every commit/upload: the new root is ACT-wrapped (readable by the publisher's and grantees' nodes only). First commit creates a history → `fs.act_history` |
| `act_history` | None | the history that unlocks protected roots (reading) / to continue publishing into (with `act=True`). Makes this an ACT instance: **every root reference is treated as protected**, children never |
| `act_publisher` | None (= this node's key) | the publisher's compressed public key (66 hex), mandatory for protected reads; defaults to the reading node's own |
| `act_timestamp` | None | read as of a moment in the history (`swarm-act-timestamp`) |
| `allow_gateway` | False | explicit opt-in for a non-owned endpoint |
| `verify` | None | BMT-verify fetched chunks; auto: on for gateways, off for own node |
| `index` | False | maintain `.swarmfs/index.json` on every commit: one file listing every entry's path, reference, size and metadata, so `ls`/`find`/`info` cost **one fetch** instead of one per trie node (2,000 files, local node: `find()` 2.22 s → 0.05 s, `ls(detail=True)` 44.6 s → 0.31 s). Off by default — it changes the root. Reading uses an index whenever present; a commit with this off *deletes* one it finds, so a stale index can never answer. `.swarmfs/` is hidden from listings but readable by name |
| `local_store` | None | path (or `LocalStore`) — local-first mode: offline commits, background push, local-first reads |
| `block_size` | 1 MiB | readahead/block-cache size for opened files |
| `timeout` | 120 | per-request seconds |

Methods beyond the fsspec standard surface:

| member | signature | semantics |
|---|---|---|
| `SwarmFileSystem.upload` | `(lpath, rpath=None, content_type=None, encrypt=False, redundancy=None)` | one-liner: upload a file or directory, return the new reference. |
| `SwarmFileSystem.download` | `(rpath, lpath, **kwargs)` | alias of `get`. |
| `SwarmFileSystem.put_blob` | `(data, stamp=None)` | upload one payload → its bare **data reference**: no manifest, no lineage, no staging (the worker half of a distributed write). `pin`/`redundancy`/`encrypt` policy applies; always immediate; refused on an ACT instance. No `content_type` — that is manifest metadata, set when the reference is linked. |
| `SwarmFileSystem.resolve_stamp` | `(stamp=None)` | the batch id this instance would spend on a write, picked and validated now (`"auto"` resolved). In local-first mode: the batch the syncer pushes with. |
| `SwarmFileSystem.link` | `(path, reference, size=None, metadata=None)` | stage a manifest entry pointing at an existing reference (the driver half): same lineage, transaction and metadata rules as a written file, but the commit has nothing to upload for it. `size` is advisory (else read from the node); the reference must match the lineage's refBytesSize (64 hex plain, 128 encrypted) and is not fetched here. |
| `SwarmFileSystem.latest` | `(ref)` | the current head of `ref`'s lineage (read-your-writes). |
| `SwarmFileSystem.sync` | `(timeout=None)` | local-first barrier: block until every commit is network-confirmed. |
| `SwarmFileSystem.sync_status` | `()` | the local store's `StoreStatus`. |
| `SwarmFileSystem.read_reference` | `(ref, start=None, end=None)` | raw-reference read (bytes behind a ref, optionally a range) through the policy reader — verification and local-first apply. For paths inside manifests use `cat`/`open`. |
| `SwarmFileSystem.reference_size` | `(ref)` | size behind a raw reference, same path (local-first answers without reading the blob). |
| `SwarmFileSystem.discard_staged` | `()` | drop staged writes without committing. |
| `SwarmFileSystem.modified` | `(path)` | fixed epoch constant (content is immutable at a ref); checks existence. `SwarmFeedFileSystem` overrides it with the feed update's publication time. |
| `SwarmFileSystem.publisher_key` | `()` | this node's compressed public key — what readers pass as `act_publisher` for content this node protects, and what another publisher adds as a grantee. |
| `SwarmFileSystem.create_grantees` | `(keys)` | ACT: create a grantee list → `GranteeList(reference, history)`; publish with `act_history=<that history>`. Spends a stamp. |
| `SwarmFileSystem.grantees` | `(reference)` | ACT: the public keys on a grantee list (free). |
| `SwarmFileSystem.patch_grantees` | `(reference, history, add=(), revoke=())` | ACT: add/revoke keys → the **new** `GranteeList` (both fields advance). Bee refuses two patches within one second. |

`fs.transaction` batches writes into one commit per lineage; rollback
discards without uploading. `fs.commit_log` lists `CommitResult`s (with
`act_history` set on protected commits; `fs.act_history` is the current
one).
`SwarmFeedFileSystem` adds `signer=` (owner's private key hex, required
for writes) and `feed_ttl=` (feed resolution cache, 15 s); feeds are
last-write-wins. In local-first mode the feed update publishes only after
network confirmation. Two more make the mount a **pinned read-only view**
of the same stable URL: `at_root=<reference>` freezes it to one root
(the feed is never looked up) and `at=<unix seconds | datetime | ISO-8601>`
to whatever it pointed at then (resolved once per feed, then frozen; naive
times are read as UTC). Writes raise `FeedError`; `modified()` on a bzzf
path is the feed update's publication time, not the epoch constant (an
`at_root` view keeps the constant — a frozen root never changes).

## 5. Client tier

`SwarmClient` (async) and `SyncSwarmClient` (blocking, same signatures)
expose Bee endpoints directly: `bytes_get`, `bytes_post` (with
`deferred=`), `bytes_size`, `bytes_iter`, `bzz_get`, `bzz_post`,
`chunk_get`, `soc_post`, `feed_head`, `stamps_list`, `stamp_get`,
`stamp_buy`, `stamp_topup`, `stamp_dilute`, `stamp_buckets`,
`stewardship_get`, `tag_create`, `tag_get`, `chainstate`, `wallet`,
`addresses`, `grantee_create`, `grantee_get`, `grantee_patch`, `health`,
`close`. A test keeps the two surfaces in lockstep. ACT: the reads take
`act=` (an `act.Act`), the uploads `act=`/`act_history=` (see §12).

## 6. Stamps (policy tier, `swarmfs.stamps`)

Plans are pure questions; only the verbs spend money.

| name | signature | semantics |
|---|---|---|
| `stamps.StampManager` | `(client, min_ttl=60)` | resolve `"auto"`/explicit stamp to a validated batch id; `plan`/`buy`, `plan_topup`/`topup`, `plan_dilute`/`dilute`, `list_batches`, `buckets`. |
| `stamps.StampInfo` | dataclass | one batch: `batch_id`, `usable`, `ttl`, `utilization_ratio`, `depth`, …; `problem(min_ttl)` → why it's unusable, or None. |
| `stamps.suggest_depth` | `(size_bytes, *, redundancy=2, encrypted=False, risk=0.01)` | depth for a payload from Bee's own erasure tables + the bucket-overflow bound. |
| `stamps.depth_for_addresses` | `(addresses, *, extra_chunks=0, risk=0.01)` | exact depth when every chunk address is known (pair with `split`); only node-generated parity stays probabilistic. |
| `stamps.stamped_chunks` | `(data_chunks, *, redundancy=2, encrypted=False)` | how many chunks a batch is actually charged for. |
| `stamps.bucket_histogram` | `(addresses)` | Bee's `toBucket` histogram for known addresses. |
| `stamps.overflow_risk` | `(chunks, depth, *, loads=None)` | probability a bucket overflows. |
| `stamps.ttl_to_amount` | `(ttl_secs, price)` | per-chunk amount for a target TTL. |
| `stamps.amount_to_ttl` | `(amount, price)` | the inverse estimate. |
| `stamps.batch_cost_bzz` | `(amount, depth)` | total price of a batch in xBZZ. |

Facts to trust: `batchTTL` is authoritative for remaining life (`amount`
is not); topups are additive and index ~40 s after the tx; expired batches
cannot be revived; the shallowest sellable depth is 17.

## 7. Local-first store (`swarmfs.localstore`)

The invariant: a blob is deleted locally only when the journal proves
Swarm holds it. On-disk format: [localstore-format.md](localstore-format.md).

| member | signature | semantics |
|---|---|---|
| `localstore.LocalStore` | `(path, addressing="swarm", max_bytes=None, min_free_bytes=None, min_evict_ttl=604800, fetcher=None, verify_fetch=True, durability="commit", read_through=False, fetch_concurrency=32)` | open/create a store directory (flock: single writer). `max_bytes` is soft for pinned data. `durability`: `"commit"` batches fsyncs at the commit barrier, `"blob"` fsyncs per put. `read_through`: read refs this store never held through `fetcher` (verified, not stored). |
| `localstore.LocalStore.put` | `(data)` | store a blob → ref. Orphans (not yet committed) are never evicted. |
| `localstore.LocalStore.get` | `(ref)` | bytes; heals evicted refs through `fetcher` (verified, stored again); with `read_through`, reads refs never held here through it too (verified, not stored); `KeyError` unknown (or not on the network either), `BlobEvicted` known-but-no-fetcher. |
| `localstore.LocalStore.get_many` | `(refs)` | `{ref: bytes}`: local blobs from disk, the rest fetched `fetch_concurrency` at a time; a ref that cannot be fetched raises before any request is made. |
| `localstore.LocalStore.commit_root` | `(root, parent, blobs, structure=())` | journal a commit: `blobs` = the NEW blobs, `structure` = the index-node subset (eviction priority). |
| `localstore.LocalStore.mark_pushed` | `(root)` | rung: the node accepted the push (call after the fact — the lag rule). |
| `localstore.LocalStore.mark_confirmed` | `(root, batch=None, ttl=None)` | rung: verified on the network; parents first; flips blobs evictable. |
| `localstore.LocalStore.network_confirmed` | `(root)` | True iff the root and every ancestor are confirmed. |
| `localstore.LocalStore.wait_for` | `(root=None, rung="confirmed", timeout=None)` | block until a root (or all) reaches a rung. |
| `localstore.LocalStore.pin` | `(name, refs)` / `unpin(name)` | named pins: exempt refs from eviction. |
| `localstore.LocalStore.evict` | `(nbytes)` | drop up to `nbytes` of evictable blobs (payload before structure, LRU, TTL-aware). |
| `localstore.LocalStore.rebase_root` | `(root, blobs, structure=())` | app-assisted squash: collapse the lineage onto `root` with its FULL reachable set. |
| `localstore.LocalStore.gc_orphans` | `()` | delete blobs no event lists (sparing this session's staging) → `(count, bytes)`. |
| `localstore.LocalStore.scrub` | `()` | re-hash every blob; corrupt evictable dropped (re-fetch heals), corrupt pinned raises. |
| `localstore.LocalStore.status` | `()` | `StoreStatus`. |
| `localstore.LocalStore.add_listener` | `(fn)` | push notifications: `fn(event)` after every journal append. Cross-process: tail `journal.jsonl`. |
| `localstore.LocalStore.latest_root` | `()` / `has_root(root)` / `parent_of(root)` / `roots_below(rung)` | the journal as pointer and reflog. |
| `localstore.FETCH_CONCURRENCY` | `32` | network fetches `get_many` keeps in flight by default: a read of a chunk the node must fetch takes ~270 ms, and throughput grows ~4/s per request in flight up to 32 (measured against a Bee 2.8.2 light node). |
| `localstore.MemoryCacheStore` | `(inner, max_bytes=67108864)` | byte-budgeted LRU cache in front of any blob store (transparent, not a replica). |
| `localstore.BlobEvicted` | exception (`KeyError`) | known ref, bytes on Swarm, no way to fetch right now. |
| `localstore.BlobVerificationFailed` | exception | bytes do not hash to their ref (fetch, push echo, scrub, torn orphan). |
| `localstore.StoreLocked` | exception | another process holds the store's writer lock. |
| `localstore.BudgetExceededWarning` | warning | budget exceeded entirely by pinned (unpushed) data — the limit is soft. |

`StoreStatus` fields: `blob_count`, `total_bytes`, `pinned_bytes`,
`evictable_bytes`, `max_bytes`, `only_on_swarm_count`, `roots` (→ rung),
`remote_roots`, `pins`, `batch_expiries` (batch → earliest estimated
expiry — the number to watch once local is partial).

## 8. Sync worker (`swarmfs.localsync`)

| member | signature | semantics |
|---|---|---|
| `localsync.Syncer` | `(store, remote, policy=None, witness=None)` | wires itself in (journal listener + the store's fetcher); `start()`/`stop()`; context manager. A blob the network cannot retrieve is repaired: when a sampled blob of a root is missing, every blob of that root is checked and each missing one is pushed again directly from the local copy (only missing blobs are resent; `docs/bee-push-sync-findings.md`); the instance's `repaired` maps each to how often. Checks run `policy.check_concurrency` at a time, uploads `policy.push_concurrency`. |
| `localsync.Syncer.sync` | `(timeout=None)` | block until everything is network-confirmed; `TimeoutError` names the last sync error. |
| `localsync.Syncer.trusting_node_claims` | property | True when `confirm_sample == 0` — eviction safety rests on stewardship alone. |
| `localsync.BeeRemote` | `(api_url=None, stamp="auto", client=None, min_batch_ttl=86400)` | the Swarm side. `"auto"` resolves lazily (offline construction works); `stamp=None` = read-only witness shape. |
| `localsync.BeeRemote.push_blob` | `(ref, data, deferred=True)` | upload; **asserts the node returns the locally computed ref** (erasure-coding tripwire). |
| `localsync.SyncPolicy` | dataclass | `debounce=10.0`, `max_staleness=300.0`, `pinned_bytes_limit=None` (→ budget/4), `confirm_sample=0.25`, `direct_upload=False`, `backoff_base=1.0`, `backoff_max=60.0`, `check_concurrency=32`, `push_concurrency=32`. |
| `localsync.CHECK_CONCURRENCY` | `32` | how many confirmation checks (retrieve-and-verify fetches, stewardship calls) run at once; each takes about a second on a light node, almost all of it waiting. Measured, not guessed: `scripts/concurrency_sweep.py` measures your node. |
| `localsync.PUSH_CONCURRENCY` | `32` | how many uploads (the worker's deferred pushes, its direct repair re-pushes) run at once. Measured: deferred uploads level off near 900/s from 16-32 at once; direct ones grow to 85/s at 64. |
| `localsync.MIN_CONFIRM_SAMPLE` | `16` | the smallest sample `confirm_sample` takes of a root's blobs (a smaller root is checked whole); `confirm_sample=0` still turns sampling off. |

Confirmation is p2p-native: Bee's stewardship check retrieves every chunk
through the retrieval protocol from remote peers (verified from the Bee
source) — node claims alone promote no further than *pushed*.

## 9. Feeds (`swarmfs.feeds`)

The single-owner-chunk / feed primitives behind `bzzf://` — a supported
surface: swarmlite builds its snapshot history and publish path on it
(writing needs the `feeds` extra; reading and verifying do not).

| name | signature | semantics |
|---|---|---|
| `feeds.FeedSigner` | `(private_key)` | the owner's key; signs feed updates (`.owner` / `.owner_hex`), through `signer.Signer`. |
| `feeds.FeedOps` | `(client)` | feed operations over a `SwarmClient` — `update(signer, topic, index, ref, stamp)` publishes one signed update and returns its timestamp; `latest(owner, topic, verify=False, after=None)` resolves the head (`after`: Bee's lookup hint, an index known to exist, so the lookup resumes there); `at_index(owner, topic, index, verify=False)` an update by sequence index (no lookup: the address is derived); `at(owner, topic, when, verify=False)` the update in force at a unix time — a client-side binary search over `/chunks`, because Bee ignores `?at=` on sequence feeds. |
| `feeds.FeedUpdate` | `(reference, index, next_index, timestamp=None)` | one resolved update; `timestamp` is the publication time from the bee-js payload (None for formats that carry none). |
| `feeds.owner_bytes` | `(owner)` | 40-hex owner address → bytes (0x tolerated). |
| `feeds.topic_bytes` | `(topic)` | human topic string (keccak'd, bee-js convention) or raw 64-hex → bytes. |
| `feeds.feed_identifier` | `(topic, index)` | the SOC identifier of update `index` of a sequence feed. |
| `feeds.soc_address` | `(identifier, owner)` | the address the single-owner chunk lives at. |
| `feeds.verify_soc` | `(data, owner, address)` | full SOC verification: address recomputation + owner-signature recovery; raises `VerificationError`. Needs no extra. |
| `feeds.SOC_PAYLOAD_OFFSET` | constant (`105`) | where the payload starts inside a raw SOC. |
| `feeds.FeedError` | exception (`RuntimeError`) | malformed/misowned feed data, missing signer, bad SOC. |
| `signer.Signer` | `(private_key)` | a secp256k1 key (32 bytes or 64 hex, `0x` tolerated) signing the way Bee checks: `sign(data)` → 65-byte `r ‖ s ‖ v` (v 27/28) over the Ethereum signed-message digest of `keccak256(data)`; `sign_digest(digest32)` the same over a given digest; `sign_hash(hash32)` over a 32-byte hash as given, with no prefix (eth-keys' `sign_msg_hash`; only for hashes made under the caller's own domain separation); `.address` / `.address_hex`, `.public_key`. The cryptography is libsecp256k1's (coincurve, the `feeds` extra); without coincurve it refuses rather than sign in pure Python. |
| `signer.recover` | `(signature, data)` | the 20-byte address that signed `data`; `recover_digest(signature, digest32)` for a given digest. Falls back to pure Python without coincurve (no secret involved). Raises `SignatureError`. |
| `signer.verify` | `(signature, data, address)` | True iff `address` signed `data`. |
| `signer.is_canonical` | `(signature)` | True iff `signature` is spelt as `Signer` writes one: 65 bytes, `v` 27/28, `r` and `s` in range, and `s` in the lower half of the curve's order (low `s`). `recover` and `verify` read four spellings of every signature (`v` as 0/1 or 27/28; `(r, s)` or its twin `(r, n − s)` with the other `v`), and whoever holds one can write the others. A caller that tells signed things apart by their bytes, or by a hash that covers the signature, checks this beside `verify`. Pure Python; it does not say who signed. |
| `signer.recover_hash` | `(signature, hash32)` | the 20-byte address that signed `hash32` itself (no prefix); `recover_hash_key(signature, hash32)` the 65-byte uncompressed public key. `v` may be 0/1 or 27/28. Pure-Python fallback as `recover`. |
| `signer.checksum_address` | `(address)` | `0x` + a 20-byte address in EIP-55 mixed case. |
| `signer.compressed` | `(public_key)` | the 33-byte compressed form of an uncompressed public key. |
| `signer.address_of` | `(public_key)` | 20-byte address of a public key: the last 20 bytes of its keccak256. |
| `signer.message_digest` | `(digest32)` | the 32 bytes actually signed: `keccak256("\x19Ethereum Signed Message:\n32" ‖ digest32)`. |
| `signer.SignatureError` | exception (`ValueError`) | a signature that is malformed or recovers no key. |

## 10. Errors

| raised | when |
|---|---|
| `SwarmError` | base: anything node/network (an `OSError`). |
| `BeeAPIError` | HTTP error from Bee (`.status`, `.url`, `.detail`). |
| `BeePermissionError` | 401/403 — typically a gateway refusing the node-owner API. |
| `StampError` | no usable postage stamp — caught locally before upload, or a node 402. |
| `FileNotFoundError` | path/reference not found (fsspec semantics). |
| `PermissionError` | endpoint looks like a gateway and `allow_gateway` is False. |
| `ConnectionError` | node unreachable at first contact (except in local-first mode, where offline is normal). |
| `PermissionError` | an ACT instance pointed at a gateway: protected content resolves only inside a node holding an eligible key. |

## 12. Access control (`swarmfs.act`)

Swarm ACT as Bee 2.8.x implements it (measured live; details in the module
docstring and CLAUDE.md): an ACT reference is the real reference encrypted
with an access key — same length, opaque — readable only with the
publisher's **history** and **public key**, through a node holding the
publisher's or a grantee's private key. Only the root is wrapped; children
resolve normally; content stays plaintext-addressable unless also
encrypted (so `act=True` ⇒ `encrypt=True`).

| name | signature | semantics |
|---|---|---|
| `act.Act` | `(history, publisher, timestamp=None)` | the read-side header bundle; validates shapes (64-hex history, 66-hex compressed key); `.headers()` → the three/four `swarm-act-*` headers. |
| `act.ActUpload` | `(reference, history)` | what a protected upload returns (`bytes_post`/`bzz_post` with `act=True`). |
| `act.GranteeList` | `(reference, history)` | a grantee list's reference and history; both advance on every patch. |
| `act.ActReader` | `(inner, act_of, roots)` | reader wrapper: sends the ACT headers on references in `roots` only. The fs registers URL roots, feed heads, commit results and raw-reference reads there. |
| `act.ActManager` | `(client, stamps, stamp=None)` | grantee management with stamp policy: `publisher()`, `grantees(reference)`, `create_grantees(keys)`, `patch_grantees(reference, history, add, revoke)`. |
| `act.validate_grantee` | `(key)` | normalize/validate a compressed public key (Bee additionally checks it is a curve point: 400 otherwise). |

Client tier: `bytes_get`/`bytes_size`/`bytes_iter`/`bzz_get` take `act=`;
`bytes_post`/`bzz_post` take `act=`, `act_history=` and then return an
`ActUpload`; `addresses`, `grantee_create`, `grantee_get`, `grantee_patch`
are the raw endpoints (sync twins generated).

## 11. FUSE mount (`swarmfs.fuse`, `swarmfs mount`)

fsspec's generic FUSE wrapper (`fsspec.fuse.FUSEr`, on fusepy) over the
backend, **read-only by default** (kernel `ro` flag plus EROFS from every
mutating operation; `rw=True` opts into commit-on-close writes), with `0444`/`0555` modes (`0644`/`0755` writable), the mount time as the constant
timestamp, errno mapping for every operation (not-found → ENOENT, node or
network trouble → EIO, logged), and `kernel_cache` for `bzz://` mounts
only (content at a fixed reference never changes; a feed's does). The
reference is resolved *before* mounting, so setup errors raise normally
instead of producing an EIO directory. Needs the `fuse` extra and libfuse 2.

| name | signature | semantics |
|---|---|---|
| `fuse.mount` | `(url, mountpoint, *, foreground=True, threads=False, ready_file=False, allow_other=False, fs=None, fsname=None, rw=False, **storage_options)` | mount `url` (`bzz://`, `bzzf://`, bare 64/128-hex ref, or an fsspec chain such as `simplecache::bzz://…`) at an existing directory, read-only unless `rw=True` — then every file is committed on close (`flush`/`fsync`; a refused commit is the close's error), `unlink`/`rename` are `rm`/`mv` (a directory rename is one transaction), `mkdir` is a phantom directory until content lands, `chmod`/`chown`/`utimens` are accepted and ignored, a `bzz://` mount logs and prints the new root at unmount, and a Swarm filesystem's stamp is resolved *before* mounting. Blocks until unmounted; `foreground=False` runs the FUSE loop on a daemon thread and returns it. `storage_options` go to `url_to_fs` (keyed by protocol for chains). `fs=` mounts a pre-built filesystem instead — **any** fsspec filesystem (ontodag-fs mounts its lattice view this way; `url` is then just the path, `fsname` the displayed source); `kernel_cache` only when a plain `bzz://` fs is inside. Raises `ValueError` (not a Swarm URL, when resolving), `FileNotFoundError`/`NotADirectoryError` (mountpoint or path), `ImportError`/`OSError` (fusepy/libfuse missing). |
| `fuse.normalize_url` | `(url)` | bare 64/128-hex reference (with optional `/subpath`) → `bzz://<ref>…`; anything else unchanged. |
| `fuse.swarm_filesystem_of` | `(fs)` | the `SwarmFileSystem` inside a (possibly caching-wrapped) fsspec instance; `ValueError` if none. |
| `cli.main` | `(argv=None)` | the `swarmfs` console script (`python -m swarmfs`): subcommand `mount <url> <mountpoint>` with `--rw` (+ `--stamp`, `--signer` for bzzf), `--api-url`, `--allow-gateway`, `--verify`/`--no-verify`, `--timeout`, `--feed-ttl`, `-o KEY=VALUE`, `--threads`, `--allow-other`, `--debug`. Exit 0 on unmount, 1 with a one-line message on a setup error, 2 for usage. |

Command shape: `swarmfs mount bzz://<ref>[/path] <dir>`; unmount with
`fusermount -u <dir>` or Ctrl-C. The `swarmfs` script has this one
subcommand by decision — stamps, uploads and feeds are swarm-cli's job.

## 13. Distributed writes (`swarmfs.dask`)

Write a dask dataset to Swarm as **one** manifest. Needs the `dask` extra
(`pip install "swarmfs[dask]"`). Partitions are written to Parquet in
memory and uploaded on the workers with `put_blob`; their references come
back to the driver, which `link`s them inside one transaction — so one
commit, one root, and for `bzzf://` one feed update. Nothing unpicklable
crosses a process boundary (each worker builds its own filesystem from
`storage_options`), so this works on a real cluster, unlike dask's generic
`dd.to_parquet` against a Swarm URL — which gives every worker its own
lineage and therefore N unrelated roots.

| name | signature | semantics |
|---|---|---|
| `dask.to_parquet` | `(ddf, url, storage_options=None, *, name_function=None, write_index=True, partition_on=None, write_metadata_file=False, compute_kwargs=None, **parquet_kwargs)` | write `ddf` to `bzz://new/<dir>`, `bzz://<root>/<dir>` or `bzzf://<owner>/<topic>/<dir>` → `DatasetWrite`. `name_function(i)` names partitions (default `part.<i>.parquet`); `partition_on` writes hive-style `col=value/` directories and drops those columns from the data; `compute_kwargs` go to `dask.compute` (e.g. `scheduler="processes"`). `write_metadata_file=True` raises `NotImplementedError` (a `_metadata` footer would have to aggregate every partition's metadata across processes). |
| `dask.DatasetWrite` | `(url, root, written, sizes, batches)` | the result: `.root` is the new reference, `.written` path → data reference, `.paths` sorted, `.batches` the `(node, batch)` pairs used — **the dataset lives only as long as the shortest-lived of those batches**. |
| `dask.DRIVER_ONLY_OPTIONS` | constant (`{"signer"}`) | storage options withheld from workers: the feed owner's key stays on the driver, which is the only process that publishes. |

Local-first workers (`local_store=`) call `fs.sync()` before their
references are reported, so the manifest never names content the network
does not hold yet.

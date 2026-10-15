# swarmfs user guide

*(This is the tutorial — it teaches by doing. To look something up — a
storage option, a signature, an error — use the compact
[`REFERENCE.md`](REFERENCE.md), which is pinned against the code by the
test suite.)*

This is the long-form companion to the [README](../README.md). The README is a
quick reference; this guide walks through *why* things work the way they do
and gives a runnable example for every major library in the Python data
stack — pandas, Dask (DataFrame, Array, and Bag), Zarr, xarray, PyArrow, and
DuckDB. You don't need to know anything about Swarm going in.

Every example on this page was actually run against a real Bee node while
writing this guide. If you hit something that doesn't match what's shown
here, that's a bug — please open an issue.

## Table of contents

- [Setup](#setup)
- [The mental model, in plain terms](#the-mental-model-in-plain-terms)
- [pandas](#pandas)
- [Dask](#dask)
  - [dask.dataframe](#daskdataframe)
  - [dask.array (via Zarr)](#daskarray-via-zarr)
  - [dask.bag](#daskbag)
  - [Writing a dataset from many workers](#writing-a-dataset-from-many-workers)
- [Zarr](#zarr)
- [xarray](#xarray)
- [PyArrow](#pyarrow)
- [DuckDB](#duckdb)
- [Writing more than one file at a time](#writing-more-than-one-file-at-a-time)
- [Getting a stable URL: feeds](#getting-a-stable-url-feeds)
  - [Reading a feed as of a moment](#reading-a-feed-as-of-a-moment)
- [Restricting who can read: ACT](#restricting-who-can-read-act)
- [Mounting Swarm as a folder](#mounting-swarm-as-a-folder)
- [Also works with](#also-works-with)
- [Troubleshooting](#troubleshooting)
- [Where to go next](#where-to-go-next)

## Setup

You need two things before any of the examples below will work:

1. **A running Bee node.** swarmfs talks to Bee's HTTP API at
   `http://localhost:1633` by default. The
   [quick-start guide](https://docs.ethswarm.org/docs/bee/installation/quick-start)
   walks through installing and funding a light node — it takes about ten
   minutes and a small amount of xDAI/xBZZ to get going. You can point
   swarmfs at a different address with `api_url="..."` or the `BEE_API_URL`
   environment variable; see [Troubleshooting](#troubleshooting) for the
   public-gateway option if you don't want to run a node at all.

2. **A postage stamp**, if you're going to write anything (every example on
   this page writes at least once). A stamp is Swarm's name for "storage
   you've paid for" — without one, uploads fail immediately with an error
   telling you how to buy one. If you already have Bee running:

   ```bash
   swarm-cli stamp buy --depth 20 --amount 100000000
   ```

   Reading existing content needs no stamp at all — only writes do.

Install swarmfs itself, plus whichever data libraries you want to try:

```bash
pip install swarmfs pandas "dask[dataframe,array,bag]" zarr xarray pyarrow duckdb
```

## The mental model, in plain terms

If you've used S3 or a local filesystem with fsspec before, there's exactly
one idea you need to add, and it explains almost everything else in this
guide.

**On Swarm, the address of your data *is* a hash of its content.** A
64-character hex string like `c0ffee1234…` isn't a path you chose — it's
computed from what you uploaded. Upload the same bytes twice, get the same
address twice. Change one byte, get a completely different address.

This has a consequence that's different from S3-style storage: **you can't
write to an address that doesn't exist yet, because the address is the
*output* of writing, not the input.** With S3 you decide `s3://my-bucket/data.csv`
and then put bytes there. With Swarm you put bytes in, and the network hands
you back where they ended up. Every write in swarmfs follows this shape —
you'll see it in every example below as `ref = fs.upload(...)` or
`root = fs.latest("new")`.

The upside is enormous for anything read-heavy, which is most of the data
stack: **once you have a reference, that content will never silently
change out from under you.** A Parquet file, a Zarr array, a whole
directory tree — the reference is a permanent, verifiable name for exactly
those bytes. That's what makes `simplecache::bzz://<ref>/big.parquet`
perfectly safe to cache forever, and it's why nothing in this guide worries
about cache invalidation.

Two more pieces complete the picture:

- **`bzz://`** is the immutable protocol: `bzz://<reference>/path/inside`.
  Everything in this guide uses it except the very last section.
- **`bzzf://`** is the mutable one, for when you want a URL that *doesn't*
  change even though its contents do (a config file, a dataset that gets
  new partitions weekly). It's a thin layer on top of `bzz://` — see
  [Getting a stable URL: feeds](#getting-a-stable-url-feeds).

With that out of the way, everything below is just: point your favorite
library at a `bzz://` URL, or ask `fs.upload()` for one.

## pandas

The simplest possible round trip: write a Parquet file, get a reference,
read it straight back.

```python
import pandas as pd
import fsspec

df = pd.DataFrame({"id": range(5), "value": [1.1, 2.2, 3.3, 4.4, 5.5]})

fs = fsspec.filesystem("bzz", stamp="auto")
with fs.transaction:
    with fs.open("bzz://new/example.parquet", "wb") as f:
        df.to_parquet(f)
ref = fs.latest("new")
print(ref)  # e.g. "ffff5f25...4c" — this is now the permanent address

df2 = pd.read_parquet(f"bzz://{ref}/example.parquet")
```

Why the `with fs.transaction:` around a single file? It isn't strictly
necessary here — `fs.open(..., "wb")` would commit on its own the moment
you close the file. The transaction matters once you're writing more than
one file (see [Writing more than one file at a time](#writing-more-than-one-file-at-a-time));
it's shown here so the pattern looks the same everywhere in this guide. For
literally one file, `fs.upload("local.parquet")` (see the
[README](../README.md#upload-and-download-a-file)) is one line shorter and
skips the manifest machinery entirely.

`stamp="auto"` tells swarmfs to pick whichever of your postage batches has
the longest remaining lifetime — pass an explicit batch ID if you have
several and care which one is used.

## Dask

Dask has three distinct collection types, and swarmfs supports all of them
— but each one talks to storage a little differently, so each gets its own
example.

### dask.dataframe

This is the one most people reach for: a Parquet *dataset* split across
several files, read back as a single lazy DataFrame.

```python
import pandas as pd
import dask.dataframe as dd
import fsspec

fs = fsspec.filesystem("bzz", stamp="auto")
with fs.transaction:
    for i in range(3):
        part = pd.DataFrame({"id": range(i * 100, (i + 1) * 100), "part": i})
        with fs.open(f"bzz://new/sales/part.{i}.parquet", "wb") as f:
            part.to_parquet(f)
root = fs.latest("new")

ddf = dd.read_parquet(f"bzz://{root}/sales")
print(ddf.npartitions)  # 3 — swarmfs's client-side directory listing found each file
out = ddf.compute()
```

The three files went up as one transaction (one commit, one new reference
for the whole `sales/` directory). `dd.read_parquet` on a directory needs to
list what's inside it — that's swarmfs walking Swarm's manifest trie behind
the scenes (see [How it works](../README.md#how-it-works) in the README), and
it's exactly the same mechanism `fs.find()` and `fs.ls()` use directly.

### dask.array (via Zarr)

Dask's array type doesn't read Parquet — it reads chunked array storage,
and the standard chunked-array format in this ecosystem is Zarr. So a Dask
array on Swarm is really "a Zarr store on Swarm, opened with Dask instead of
NumPy":

```python
import dask.array as da
import zarr
from zarr.storage import FsspecStore
from swarmfs import SwarmFileSystem

fs = SwarmFileSystem(stamp="auto", asynchronous=True)
arr = da.random.default_rng(7).normal(size=(200, 200), chunks=(50, 50))

z = zarr.open(
    FsspecStore(fs, path="new/array"), mode="w",
    shape=arr.shape, chunks=(50, 50), dtype=arr.dtype,
)
da.store(arr, z)
root = fs.latest("new")

fs2 = SwarmFileSystem(asynchronous=True)
z2 = zarr.open(FsspecStore(fs2, read_only=True, path=f"{root}/array"), mode="r")
out = da.from_zarr(z2)
out.compute()
```

Two things worth calling out:

- **`asynchronous=True`** is needed here (unlike the pandas/dask.dataframe
  examples) because `FsspecStore` talks to the filesystem through its async
  interface directly rather than through the ordinary sync `fs.open()`
  wrapper. If you forget it, Zarr will raise a clear error rather than
  silently misbehaving.
- Each Dask chunk you write or read maps to one Zarr chunk, which maps to
  one Swarm reference inside the array's manifest. Reading a slice of a
  huge array only fetches the chunks that slice touches — this is the same
  range-request machinery that makes Parquet predicate pushdown viable,
  applied to N-dimensional arrays instead of columns.

### dask.bag

Bag is Dask's collection for unstructured or semi-structured data — lines
of text, JSON records, log files. It reads a glob of files:

```python
import json
import dask.bag as db
import fsspec

fs = fsspec.filesystem("bzz", stamp="auto")
records = [{"id": i, "tag": "a" if i % 2 else "b"} for i in range(6)]
with fs.transaction:
    for i, rec in enumerate(records):
        fs.pipe_file(f"bzz://new/events/log-{i}.json", json.dumps(rec).encode())
root = fs.latest("new")

bag = db.read_text(f"bzz://{root}/events/*.json").map(json.loads)
out = bag.compute(scheduler="threads")
```

**Use `scheduler="threads"` (or leave Dask's default single-machine
scheduler in place) rather than the multiprocessing scheduler.** The
`fs` object holds a live aiohttp session and an event loop thread; those
can't be pickled across a process boundary, which is what Dask's
multiprocessing scheduler needs to do. This isn't a swarmfs limitation as
such — it's true of any fsspec backend with real network state — but it's
easy to trip over since multiprocessing is Dask's default scheduler in some
configurations.

### Writing a dataset from many workers

The same process boundary has a second consequence, on the write side, and
it is worth being blunt about it: **`dd.to_parquet("bzz://new/sales")` does
not do what you want.** It runs on the workers, and a Swarm write is
staged and committed per filesystem instance — so each worker commits its
own manifest. You get N unrelated references, N stamp validations, and no
way to find them, because the driver never sees them. Nothing errors; the
result is just not one dataset.

Use `swarmfs.dask` instead (`pip install "swarmfs[dask]"`), which is the
channel dask's own writer has no room for:

```python
import swarmfs.dask as sd

res = sd.to_parquet(ddf, "bzz://new/sales", storage_options={"stamp": "auto"})
res.root        # ONE reference for the whole dataset — one commit
res.paths       # ['part.0.parquet', 'part.1.parquet', ...]
res.batches     # {(node, batch)} the partitions were stamped with

dd.read_parquet(f"bzz://{res.root}/sales").compute()
```

Each worker writes its partition to Parquet in memory and uploads it,
getting back a reference; those come home to the driver, which links them
into a single manifest in one transaction. Nothing unpicklable travels —
the worker builds its own filesystem from `storage_options` — so this one
*does* work with `compute_kwargs={"scheduler": "processes"}` or a
`distributed` cluster.

For a dataset with hundreds or thousands of partitions, add
`"index": True` to `storage_options`. Swarm has no server-side listing
endpoint, so reading a directory normally walks the manifest trie one
request per node; `index=True` makes each commit write a small index file
at the root, and listings then cost a single fetch (on a 2,000-file
dataset: `ls(detail=True)` drops from 45 seconds to a third of one). It is
off by default because it changes the dataset's reference — an indexed
manifest is no longer byte-identical to a plain upload of the same tree.

Two things fall out of Swarm's model rather than from dask:

- **Stamps are per node.** One node for the cluster and every worker uses
  the same batch. Several nodes and each spends its own — then the dataset
  lives only as long as the shortest-lived batch among them, which is why
  `res.batches` reports the `(node, batch)` pairs: only the uploading
  process could know them.
- **A feed destination publishes once.** `sd.to_parquet(ddf,
  f"bzzf://{owner}/sales", storage_options={..., "signer": key})` advances
  the feed a single time, when the one commit lands. The `signer` never
  leaves the driver — workers only upload blobs, so they are not handed the
  feed owner's private key.

## Zarr

The Dask example above went through Zarr already, but Zarr stands on its
own — plenty of scientific and ML workflows use chunked arrays without
Dask at all, just NumPy:

```python
import numpy as np
import zarr
from zarr.storage import FsspecStore
from swarmfs import SwarmFileSystem

fs = SwarmFileSystem(stamp="auto", asynchronous=True)
z = zarr.open(
    FsspecStore(fs, path="new/grid"), mode="w",
    shape=(1000,), chunks=(100,), dtype="f8",
)
z[:] = np.arange(1000, dtype="f8")
root = fs.latest("new")

fs2 = SwarmFileSystem(asynchronous=True)
z2 = zarr.open(FsspecStore(fs2, read_only=True, path=f"{root}/grid"), mode="r")
z2[200:210]  # fetches only the one 100-element chunk that slice falls in
```

This is the flagship demo for why swarmfs exists: `fs.get_mapper()` /
`FsspecStore` turn Swarm into a `MutableMapping`, and Zarr doesn't need to
know or care that the storage underneath is a content-addressed P2P
network rather than a local disk.

## xarray

xarray builds labeled, multi-dimensional datasets on top of Zarr, so this
example looks almost identical to the Zarr one — xarray just adds
coordinates and variable names:

```python
import numpy as np
import xarray as xr
from zarr.storage import FsspecStore
from swarmfs import SwarmFileSystem

fs = SwarmFileSystem(stamp="auto", asynchronous=True)
ds = xr.Dataset(
    {"temperature": (("x", "y"), np.random.default_rng(11).normal(15, 3, (8, 12)))},
    coords={"x": np.arange(8), "y": np.arange(12)},
)
ds.to_zarr(FsspecStore(fs, path="new/climate"), mode="w", consolidated=False)
root = fs.latest("new")

fs2 = SwarmFileSystem(asynchronous=True)
out = xr.open_zarr(
    FsspecStore(fs2, read_only=True, path=f"{root}/climate"), consolidated=False,
).load()
```

`consolidated=False` is there because xarray's "consolidated metadata"
optimization pre-fetches the whole store's metadata as one JSON blob — a
nice trick for slow object storage, but unnecessary here since swarmfs
already batches metadata lookups efficiently, and it avoids an extra
round trip through the manifest for a store this small.

## PyArrow

PyArrow underlies pandas' own Parquet reader, but using it directly gets
you two things pandas doesn't expose as easily: reading/writing Arrow
tables without going through pandas at all, and `pyarrow.dataset`, which
pushes filters down to the file level.

```python
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds
import fsspec

fs = fsspec.filesystem("bzz", stamp="auto")
table = pa.table({"id": range(10), "city": ["ny", "sf"] * 5})
with fs.transaction:
    with fs.open("bzz://new/city.parquet", "wb") as f:
        pq.write_table(table, f)
root = fs.latest("new")

with fs.open(f"bzz://{root}/city.parquet", "rb") as f:
    t2 = pq.read_table(f)

# predicate pushdown: only the row groups matching the filter are fetched
dataset = ds.dataset(f"{root}/city.parquet", filesystem=fs, format="parquet")
ny_only = dataset.to_table(filter=ds.field("city") == "ny")
```

`pyarrow.dataset.dataset(..., filesystem=fs)` is the same pattern
`dask.dataframe` and DuckDB (below) use internally — pass swarmfs's `fs`
object as `filesystem=`, and the library's own predicate-pushdown and
range-request logic does the rest, hitting Swarm through swarmfs's
`_fetch_range` under the hood.

## DuckDB

DuckDB can query Parquet files directly off Swarm by registering the
swarmfs filesystem object with its fsspec bridge:

```python
import pandas as pd
import fsspec
import duckdb

fs = fsspec.filesystem("bzz", stamp="auto")
df = pd.DataFrame({"id": range(20), "amount": [i * 1.5 for i in range(20)]})
with fs.transaction:
    with fs.open("bzz://new/orders.parquet", "wb") as f:
        df.to_parquet(f)
root = fs.latest("new")

con = duckdb.connect()
con.register_filesystem(fs)
con.execute(
    f"SELECT sum(amount) AS total FROM read_parquet('bzz://{root}/orders.parquet')"
).fetchone()
```

`register_filesystem` is the one line that's different from a local file —
everything after it is ordinary SQL, unaware that `bzz://` isn't a local
path.

## Writing more than one file at a time

Every example above that writes more than one file wraps the writes in
`with fs.transaction:`. Two things this buys you:

- **One commit instead of many.** Without a transaction, each `pipe_file` /
  `open(..., "wb")` call commits (and re-uploads the manifest) on its own.
  Inside a transaction, all the writes land in one commit at the end — one
  new manifest patch, one new reference.
- **All-or-nothing.** If an exception is raised inside the `with` block,
  nothing is uploaded at all — staged writes are simply discarded. You
  never end up with a half-written dataset.

If you only ever write one file (or one directory as a unit), you don't
need a transaction — `fs.upload("local_file_or_dir")` is the one-line
version, covered in the [README](../README.md#upload-and-download-a-file).

Every commit, transactional or not, leaves the *previous* reference
completely untouched — it's a new manifest, not an edit of the old one.
That means every commit doubles as a free snapshot: keep the old reference
around and you have a permanent before-picture, with no extra bookkeeping.

**Writing without the network (local-first).** Pass
`local_store="~/.myapp/store", redundancy=0` when you create the
filesystem (the store then names each upload's level itself: 1 for a blob
that fits one chunk, which keeps two copies of it elsewhere, 0 above), and
commits stop touching the network at all: they land in the
local store directory instantly (no postage stamp needed at commit time)
and a background worker uploads and *confirms* them on Swarm afterwards.
You can write a dataset on a plane, read every bit of it back — `ls`,
ranged reads, the lot — and let it sync when you land; `fs.sync()` blocks
until everything is provably on the network, `fs.sync_status()` shows how
far along it is. The worker uploads, checks and re-sends 32 blobs at a time
(a light node answers each check in about a second), and a blob the network
lost after accepting it is uploaded again from the local copy. The [README](../README.md#local-first-writes) has the
short version; the full design is in
[localstore-design.md](localstore-design.md).

## Getting a stable URL: feeds

Everything above produces a new reference every time you write. That's
exactly right for one-shot datasets, but awkward for anything you expect to
update — a live dashboard's backing data, an application's config file,
a dataset that gains a new partition every day. For that, swarmfs has
`bzzf://`, the mutable protocol:

```python
ffs = fsspec.filesystem("bzzf", stamp="auto", signer="<private key hex>")
ffs.pipe_file(f"bzzf://{owner}/my-app/config.json", b'{"v": 2}')
# readers use the same URL, no key needed, and always see the latest write
data = fsspec.filesystem("bzzf").cat(f"bzzf://{owner}/my-app/config.json")
```

Under the hood a feed is just an extra layer on top of everything above:
writes still go through the same commit machinery and produce a new `bzz://`
reference each time, but that reference gets published to a small piece of
state (the "feed") that a stable `owner/topic` URL always resolves to the
latest version of. Reading needs no key; writing does, because only the
feed's owner is allowed to update it. See the
[feeds section](../README.md#mutable-feeds-bzzf) of the README for the full
picture, including what "last-write-wins" means if two processes update the
same feed concurrently.

### Reading a feed as of a moment

A `bzzf://` URL normally means "whatever is there now", which is the point
— but a pipeline that has to be reproducible, or a reader that wants the
version it saw yesterday, needs the same URL to stop moving. Two storage
options pin it, and they work for every fsspec consumer because the *paths*
stay the same — only the filesystem's options change:

```python
# frozen at one root — the feed is never even looked up
snap = fsspec.filesystem("bzzf", at_root="<64-hex reference>")
snap.cat(f"bzzf://{owner}/my-app/config.json")      # that exact version

# as of a moment: unix seconds, a datetime, or ISO-8601 (naive = UTC)
past = fsspec.filesystem("bzzf", at="2026-09-01T12:00Z")
past.cat(f"bzzf://{owner}/my-app/config.json")      # what it said then

import dask.dataframe as dd
dd.read_parquet(f"bzzf://{owner}/sales/",           # every consumer, unchanged
                storage_options={"at": "2026-09-01T12:00Z"})
```

Both are read-only views: a write raises rather than silently advancing the
feed past the version you pinned. `fs.modified(path)` on an ordinary
`bzzf://` mount tells you when the update you are reading was published
(useful for cache invalidation); on a frozen view it stays at the epoch,
because a fixed root cannot change.

Where does the reference for `at_root=` come from? `fs.latest("bzzf://owner/topic")`
after a write, or `fs.commit_log[-1].new_root` — the same value the write
path already hands you.

## Restricting who can read: ACT

Everything so far is either public (anyone with the reference reads it) or
private by secrecy (`encrypt=True`: the decryption key rides in the
reference, so sharing the reference shares the data). ACT — Swarm's Access
Control Trie — adds the third option: a publisher names the *nodes* that
may read, by public key, and can add or revoke them later without
re-uploading anything.

The publisher's side:

```python
import fsspec

pub = fsspec.filesystem("bzz", stamp="auto", act=True)
root = pub.upload("quarterly/")        # a directory of Parquet files, say
history = pub.act_history
print(root, history)                   # keep BOTH; the history unlocks the content
```

`act=True` does two things to every commit and upload: the content is
encrypted (`encrypt` defaults to on under ACT — more on why below) and the
root reference is wrapped so that only authorized nodes can resolve it.
The first protected commit creates a **history** — the record of who holds
the access key — and later commits on the same instance continue it. To
continue it from a new process, pass it back: `act=True,
act_history=history`.

A reader's side (on a node whose key is the publisher's or a grantee's):

```python
reader = fsspec.filesystem("bzz", act_history=history,
                           act_publisher=publisher_key)   # from pub.publisher_key()
df = pd.read_parquet(f"bzz://{root}/q3.parquet", filesystem=reader)
```

`act_publisher` is the publisher's compressed public key; it defaults to
the reading node's own key, which is exactly right when the publisher
reads their own data. Anyone without the history — or reading through a
node that holds no eligible key — gets `FileNotFoundError`: protected
content is invisible, not forbidden.

Granting access to others:

```python
gl = pub.create_grantees([alice_key, bob_key])     # their nodes' public keys
pub2 = fsspec.filesystem("bzz", stamp="auto", act=True, act_history=gl.history)
root = pub2.upload("quarterly/")                    # readable by alice, bob, and you

gl = pub.patch_grantees(gl.reference, gl.history, revoke=[bob_key])
# keep the *new* gl: reference and history both advance on every patch
```

A node's key is `fs.publisher_key()` (Bee's `GET /addresses` →
`publicKey`); grantees send you theirs. Bee refuses two patches within the
same second.

Things worth knowing, all measured against a real node:

- **An ACT reference looks like any other.** It is the real reference
  encrypted with the access key — 64 hex over plain content, 128 hex over
  encrypted — so nothing in the URL says "protected". swarmfs treats
  **every root reference on an instance with ACT options as protected**,
  and child references (the files inside a manifest) never are, because
  that is how Bee lays out a protected directory: only the entry point is
  wrapped.
- **ACT is access control, not confidentiality.** Under plain ACT the
  content stays where any node storing its chunks can read it, and the
  underlying reference is even exposed to authorized readers. That is why
  `act=True` turns `encrypt` on; pass `encrypt=False` explicitly (you get
  a warning) if you really want the entry point hidden but the bytes
  plain.
- **Only your own node.** Decryption of the reference happens inside the
  node with *its* private key. A public gateway holds no key of yours, so
  an ACT instance refuses gateways outright, and `verify=True` is refused
  too (an ACT reference is not a content address to verify against).
  `local_store` is likewise incompatible.
- **The history is the key.** It is on `fs.act_history` and on every
  `CommitResult`; swarmfs never writes it anywhere for you. Lose it and the
  content is gone, for the publisher too.
- **No separate key distribution.** With ACT plus encryption a grantee
  does *not* need to be sent the content's decryption key: an encrypted
  reference is address + key, and ACT wraps that whole reference, so the
  key travels inside what ACT protects. The access key that unwraps it is
  stored once per grantee, encrypted to their public key (Bee derives a
  shared secret from the grantee's public key and its own private key,
  ECDH-style, and the grantee's node derives the same one from theirs).
  What a grantee has to receive out of band is three non-secret values —
  the `bzz://` URL, the history address, the publisher's public key — and
  everything else happens inside their node. Revocation removes their
  copy of the access key going forward; it cannot recall a key or data
  they already unwrapped, which is inherent to any encryption scheme.
- **Interoperable with the rest of Swarm.** swarmfs adds nothing to ACT
  on the wire: the same `Swarm-Act-*` headers and `/grantee` endpoints
  that swarm-cli and bee-js use. Content protected with swarmfs is
  readable with `swarm-cli download --act …` or bee-js given the same
  history and publisher key, and vice versa. Two conventions are
  swarmfs's own and client-side only: `act=True` turns encryption on
  (other tools leave that to you), and ACT headers are sent for root
  references only (which is simply how Bee lays protected content out).
- **Feeds work unchanged.** A `bzzf://` feed whose writer has `act=True`
  publishes ACT references; a reader with the history follows it.

## Mounting Swarm as a folder

Not everything speaks fsspec. A shell pipeline, a text editor, `rsync`, a
compiled tool that wants a path — for those, a reference (or a feed) can
be mounted as a plain directory with FUSE:

```bash
pip install "swarmfs[fuse]"        # and the system library: apt install libfuse2
                                   # (libfuse2t64 on Ubuntu 24.04+; macFUSE on macOS)
mkdir -p ~/mnt/dataset
swarmfs mount bzz://<reference> ~/mnt/dataset
```

That blocks until you unmount (`fusermount -u ~/mnt/dataset` from another
shell, or Ctrl-C). Meanwhile:

```bash
ls -la ~/mnt/dataset/data
duckdb -c "select count(*) from '~/mnt/dataset/data/*.parquet'"
rsync -a ~/mnt/dataset/ ./local-copy/
```

Things worth knowing:

- **It is read-only by default.** A `bzz://` reference cannot change, so
  there is nothing to write *to*; a `bzzf://<owner>/<topic>` mount is a
  live, read-only view of the feed that picks up new publications (the
  feed is re-resolved every `--feed-ttl` seconds, 15 by default). Write
  attempts fail with "Read-only file system".
- **`--rw` makes it writable: every saved file is one commit.** On a
  `bzz://` mount each commit yields a new root; the mount keeps showing the
  latest state, and the final root is printed when you unmount (the
  original reference is untouched — every commit was a snapshot). On a
  `bzzf://` mount, `--rw --signer <private key>` publishes the feed on
  every commit, so the URL never changes. What to expect from a shell:
  `cp`, `mv`, `rm`, `mkdir`, editors and `rsync` all work; the commit
  happens when a file is *closed*, and a refused commit (no usable stamp,
  say — checked once before mounting, too) comes back as an error from the
  close, not silently later; a `mkdir`'d directory is empty and real only
  once something is saved in it, because a Mantaray manifest has no empty
  directories; `chmod`, `chown` and `touch -t` are accepted and ignored — a
  content address has no mode or mtime. Writes are buffered per file (in
  memory up to 16 MiB, then a temporary file) until close, so a 2 GB copy
  needs 2 GB of temporary disk, not memory. Each commit costs postage.
- **Mount a sub-directory** by putting it in the URL:
  `swarmfs mount <ref>/data ~/mnt/data`. A bare 64-hex (or 128-hex,
  encrypted) reference is accepted as shorthand for `bzz://<ref>`.
- **Local disk caching** is the same fsspec URL chaining as everywhere
  else: `swarmfs mount 'simplecache::bzz://<ref>' ~/mnt/x -o
  simplecache-cache_storage=/var/tmp/swarm-cache`.
- **Node options** mirror the storage options: `--api-url`,
  `--allow-gateway` (chunk verification turns on automatically, as it does
  in Python), `--verify`/`--no-verify`, `--timeout`, and `-o key=value` for
  anything else.
- **Setup problems fail in the terminal, not in the mount**: a bad
  reference, an unreachable node, a refused gateway, or a missing
  mountpoint each produce one line and exit code 1 — you never get a
  directory where every command says "Input/output error".
- From Python: `swarmfs.fuse.mount(url, mountpoint, rw=...)` does the same
  (`foreground=False` runs it on a thread and returns it); `fs=` mounts any
  fsspec filesystem with the same policy, read-only or writable.

## Knowing a reference before you upload

Swarm addresses are computable: the reference *is* a hash of the content's
chunk tree, so you can work it out locally with no node, no stamp and no
network.

```python
import swarmfs

data = open("report.parquet", "rb").read()
ref = swarmfs.content_address(data)          # what Bee would return
root, chunks = swarmfs.split(data)           # every chunk, keyed by address
```

Uses for it:

- **Check before paying.** Ask a gateway for `ref` and skip the upload (and the
  stamp) if the network already has that content.
- **Name local blobs by their Swarm address**, so an offline directory and a
  published store share one address space — recordstore's `DirBytesStore`
  offers exactly this as `addressing="swarm"`.
- **Build fixtures at real addresses**, which is what lets verification code be
  tested without a node.

It needs nothing beyond the base install (keccak256 is a base dependency since 0.9).

**The caveat, and it is easy to trip over.** The computed reference is for a
*plain* upload. Erasure coding adds parity chunks, which change every
intermediate node and therefore the root — and only the node can generate
parity, so a redundant upload's reference is not predictable offline. A blob
that fits one chunk is the exception: it has no intermediate, and what a
level adds is copies of it under other addresses, so its reference holds at
any level. `swarmfs.redundancy_for(len(data))` names the highest level that
keeps your computed reference (1 up to 4 KB, 0 above). swarmfs writes with
`redundancy=2` by default, and Bee defaults to 1, so:

```python
fs = fsspec.filesystem("bzz", stamp="auto", redundancy=0)   # match local refs
```

A root produced with redundancy is recognisable: Bee sets the top byte of the
chunk's span to `0x80 | level` (which is why the reader masks it off when
decoding lengths).

## Also works with

Everything above got a full runnable example because they're the libraries
most people in the target audience reach for first. But any library that
consumes an fsspec filesystem (or a `path`/`filesystem` pair, or an fsspec
URL) gets Swarm support the same way, with no swarmfs-specific code. Some
other libraries worth knowing about:

- **[Intake](https://intake.readthedocs.io/)** — data source cataloguing and
  loading. A catalog entry pointing at a `bzz://` URL works the same as one
  pointing at `s3://` or a local path.
- **[DVC](https://dvc.org/)** — version control for machine learning
  projects. DVC's fsspec-based remotes can target `bzz://`/`bzzf://` the
  same way they target any other remote, giving DVC-tracked datasets a
  content-addressed, verifiable backing store.
- **[Kedro](https://kedro.org/)** — a framework for reproducible, modular
  data science pipelines. Kedro's `DataCatalog` datasets accept an fsspec
  `filepath`/`protocol`, so pipeline inputs and outputs can live on Swarm
  without touching pipeline code.
- **[pyxet](https://github.com/xetdata/pyxet)** — mounts and accesses very
  large datasets from XetHub; another fsspec-filesystem consumer in the
  same shape as the examples above.
- **[Hugging Face 🤗 Datasets](https://huggingface.co/docs/datasets/)** —
  loading and manipulating data for deep learning models. `load_dataset`
  and friends accept fsspec URLs, so training data can be read straight off
  Swarm.
- **[petl](https://petl.readthedocs.io/)** — a general-purpose package for
  extracting, transforming, and loading tables of data, also built on
  fsspec for its file-based sources and sinks.

(pandas, Zarr, xarray, and PyArrow are also fsspec-based — see their
dedicated sections above.)

## Troubleshooting

**"no usable postage stamp"** — you're trying to write without a valid
stamp. Buy one (`swarm-cli stamp buy --depth 20 --amount 100000000`) or
check `fs.info()`-style tools against `GET /stamps` on your node to see why
an existing one isn't usable (expired, still syncing, or full).

**A batch is running out of time** — extend it rather than republishing;
the content keeps its reference, since the stamp is what pays for the
chunks, not the addressing. `StampManager.plan_topup(batch,
ttl_secs=...)` prices it (also `total_ttl_secs=` to extend *to* a total,
or `budget_bzz=` to cap the spend) and `topup(batch, plan.added_amount)`
applies it, waiting out the ~40 s the node needs to index the change.
Topups add to the remaining life, so a small one now costs nothing in
the long run. An **expired** batch cannot be topped up — the node drops
it — so monitor `batchTTL` (`list_batches()` + `StampInfo.problem(a_week)`)
instead of finding out afterwards.

**`402 "batch is overissued"` / a batch is nearly full**
(`utilizationRatio` close to 1.0) — a chunk hashed into a bucket that is
already full. On an immutable batch Bee refuses that chunk, so the upload
fails; the batch is **not** destroyed and everything already stamped keeps
its stamp. That needs capacity, not time: `plan_dilute(batch, depth + 1)` /
`dilute(...)`, which doubles every bucket's capacity while preserving the
counters — then retry, and since addressing is deterministic you get the
same root back. Dilution costs only gas, but spreads the same balance over
twice the chunks, roughly halving the remaining TTL per step, so dilute
*first* and top up after, or you pay for time the dilution throws away.

(On a *mutable* batch the same collision instead resets the bucket counter
and reuses the stamp index, silently invalidating the chunk stamped there
before — so immutability turns quiet data loss into a loud 402.)

**"looks like a public gateway"** — swarmfs's default stance is "run your
own node"; an endpoint where it can't detect that you own it (the
node-owner `/stamps` API is unreachable) is treated as a shared public
gateway and refused unless you pass `allow_gateway=True`. On that path,
every chunk you read is verified client-side against its content hash, so
even an untrusted gateway can't hand you tampered data — but running your
own light node avoids the question entirely.

**Protected content comes back as "not found"** — ACT makes content
invisible rather than forbidden. Check, in order: the reader has the
`act_history` the content was published under (a grantee list's history
after a patch is a *new* one); `act_publisher` is the publisher's key (it
defaults to the reading node's own, which is only right for the
publisher); and the node you read through holds the publisher's or a
grantee's private key — a gateway never does. A well-formed key that is
not a real curve point is a `BeeAPIError` 400, not a 404.

**`swarmfs mount` says fusepy or libfuse is missing** — the Python side
is the `fuse` extra (`pip install "swarmfs[fuse]"`); the C library is a
system package, and it has to be libfuse **2** (fusepy does not load
libfuse3): `apt install libfuse2` — `libfuse2t64` on Ubuntu 24.04 and
later — or macFUSE on macOS. `/dev/fuse` also has to exist and be
accessible, which it is not in many containers.

**Everything hangs or the wrong data comes back** — check `fs.trusted` and
`fs.verify_active` on your filesystem instance; if you expected verification
and it's off (or vice versa), pass `verify=True` / `verify=False` explicitly
rather than relying on the gateway/node auto-detection.

**A library complains it can't pickle the filesystem, or spawns processes
that fail oddly** — this is the same issue called out in the
[dask.bag section](#daskbag): the `fs` object holds live network state
(an aiohttp session, an event loop thread) that can't cross a process
boundary. Use threads, not processes, for parallelism against swarmfs.

## Where to go next

- [README.md](../README.md) — the quick reference: installation, the
  upload/download one-liners, the three API tiers (fsspec / `SwarmClient` /
  raw HTTP), and how the Mantaray manifest trie works under the hood.
- [../ROADMAP.md](../ROADMAP.md) — what's implemented, what's planned, and the
  status of Bee's upstream server-side listing feature request
  ([ethersphere/bee#5535](https://github.com/ethersphere/bee/issues/5535)),
  which will make listing large collections significantly faster once it
  ships.
- The [Bee documentation](https://docs.ethswarm.org/docs/) for everything
  below the Python layer: running and funding a node, how postage stamps
  and storage pricing work, and the Swarm network itself.

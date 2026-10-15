"""The sync worker's contract: roots climb the durability ladder in the
background, the journal never over-claims, and a crash at any point during
a push recovers by idempotent re-push.

Everything here drives `Syncer` against a protocol-level `FakeRemote`
(failure injection, wrong bytes, stewardship lies); the one test that
talks to a real Bee is gated on SWARMFS_TEST_BEE like the rest of the
integration layer. Timings: debounce/staleness are near-zero so rounds
fire immediately; assertions use generous wait_for timeouts, never sleeps.
"""

import hashlib
import os

import threading
import time

import pytest

from swarmfs.localstore import (
    BlobVerificationFailed,
    CONFIRMED,
    COMMITTED,
    LocalStore,
    PUSHED,
)
from swarmfs.localsync import BeeRemote, SyncPolicy, Syncer

WAIT = 10  # generous; tests pass in milliseconds when healthy


def fast_policy(**kw):
    kw.setdefault("debounce", 0.0)
    kw.setdefault("max_staleness", 0.1)
    kw.setdefault("backoff_base", 0.02)
    kw.setdefault("backoff_max", 0.05)
    kw.setdefault("confirm_sample", 1.0)  # verify everything in tests
    return SyncPolicy(**kw)


class FakeRemote:
    """Protocol twin of BeeRemote with failure injection."""

    def __init__(self):
        self.blobs = {}
        self.pushes = 0
        self.fail_after = None    # raise after N successful pushes
        self.retrievable = True
        self.corrupt = {}         # ref -> bytes served instead
        self.lose = set()         # refs whose deferred push is lost in delivery
        self.lost = set()         # ... and are now missing from the network
        self.direct = []          # refs pushed again as direct uploads
        self._push_lock = threading.Lock()  # pushes arrive from a pool

    def push_blob(self, ref, data, deferred=True):
        with self._push_lock:
            if self.fail_after is not None and self.pushes >= self.fail_after:
                raise ConnectionError("injected: network down")
            self.blobs[ref] = data
            self.pushes += 1
            if not deferred:
                self.direct.append(ref)
                self.lost.discard(ref)
            elif ref in self.lose:
                self.lost.add(ref)    # a shallow receipt: counted, never kept

    def fetch(self, ref):
        if ref in self.corrupt:
            return self.corrupt[ref]
        return self.blobs[ref]

    def is_retrievable(self, ref):
        return self.retrievable and ref in self.blobs and ref not in self.lost

    def batch_info(self):
        return "fakebatch", 1e9


@pytest.fixture
def store(tmp_path):
    s = LocalStore(str(tmp_path / "store"), addressing="sha256")
    yield s
    s.close()


def commit_blobs(store, *datas, parent=None):
    refs = [store.put(d) for d in datas]
    root = refs[0]
    store.commit_root(root, parent, refs)
    return root, refs


# -- the happy path ------------------------------------------------------------


def test_commit_reaches_network_confirmed(store):
    remote = FakeRemote()
    with Syncer(store, remote, fast_policy()):
        root, refs = commit_blobs(store, b"a" * 10, b"b" * 10)
        assert store.wait_for(root, CONFIRMED, timeout=WAIT)
        assert set(refs) <= set(remote.blobs)
        state = store.status()
        assert state.roots[root] == CONFIRMED


def test_lineage_confirms_in_order(store):
    remote = FakeRemote()
    with Syncer(store, remote, fast_policy()):
        r1, _ = commit_blobs(store, b"one")
        r2, _ = commit_blobs(store, b"two", parent=r1)
        r3, _ = commit_blobs(store, b"three", parent=r2)
        assert store.wait_for(r3, CONFIRMED, timeout=WAIT)
        # network_confirmed(r3) composes over ancestry, so this implies the
        # parent-before-child confirmation rule never tripped.
        assert store.network_confirmed(r3)


def test_sync_barrier_and_status(store):
    remote = FakeRemote()
    syncer = Syncer(store, remote, fast_policy()).start()
    try:
        for i in range(5):
            commit_blobs(store, f"blob-{i}".encode())
        syncer.sync(timeout=WAIT)
        assert all(rung == CONFIRMED
                   for rung in store.status().roots.values())
        assert syncer.last_error is None
    finally:
        syncer.stop()


def test_listener_sees_ladder_events(store):
    remote = FakeRemote()
    events = []
    store.add_listener(lambda ev: events.append(ev["ev"]))
    with Syncer(store, remote, fast_policy()) as syncer:
        commit_blobs(store, b"watched")
        syncer.sync(timeout=WAIT)
    assert events == ["committed", "pushed", "confirmed"]


# -- crash injection: idempotent re-push ------------------------------------------


def test_push_interrupted_at_every_point_recovers(tmp_path):
    """The L1 acceptance criterion: die after any number of uploaded blobs,
    reopen, re-push idempotently — the journal never over-claims, the
    remote converges to the full set."""
    datas = [f"blob-{i}".encode() * 4 for i in range(4)]
    for fail_at in range(len(datas)):
        sdir = str(tmp_path / f"s{fail_at}")
        store = LocalStore(sdir, addressing="sha256")
        remote = FakeRemote()
        remote.fail_after = fail_at
        with Syncer(store, remote, fast_policy()) as syncer:
            root, refs = commit_blobs(store, *datas)
            # the worker hits the injected failure and enters backoff
            assert not store.wait_for(root, PUSHED, timeout=0.3)
            assert store.status().roots[root] == COMMITTED  # under-claims
        store.close()

        # "restart": reopen the same store dir, heal the network
        store = LocalStore(sdir, addressing="sha256")
        remote.fail_after = None
        with Syncer(store, remote, fast_policy()) as syncer:
            syncer.sync(timeout=WAIT)
        assert set(refs) <= set(remote.blobs)
        assert store.status().roots[root] == CONFIRMED
        store.close()


def test_backoff_keeps_store_usable_then_converges(store):
    remote = FakeRemote()
    remote.fail_after = 0  # nothing gets through
    with Syncer(store, remote, fast_policy()) as syncer:
        root, _ = commit_blobs(store, b"offline work")
        assert not store.wait_for(root, PUSHED, timeout=0.3)
        assert syncer.state == "backoff"
        assert isinstance(syncer.last_error, ConnectionError)
        # local-first: the store stays fully usable while offline
        r2, _ = commit_blobs(store, b"more offline work", parent=root)
        remote.fail_after = None  # network returns
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(r2)


# -- verification ------------------------------------------------------------------


def test_confirmation_rejects_wrong_bytes(store):
    remote = FakeRemote()
    with Syncer(store, remote, fast_policy()) as syncer:
        root, refs = commit_blobs(store, b"genuine")
        remote.corrupt[refs[0]] = b"forged"
        assert not store.wait_for(root, CONFIRMED, timeout=0.5)
        assert isinstance(syncer.last_error, BlobVerificationFailed)
        assert store.status().roots[root] == PUSHED  # pushed, NOT confirmed


def test_stewardship_false_defers_confirmation(store):
    remote = FakeRemote()
    remote.retrievable = False
    with Syncer(store, remote, fast_policy()) as syncer:
        root, _ = commit_blobs(store, b"pending")
        assert not store.wait_for(root, CONFIRMED, timeout=0.3)
        remote.retrievable = True
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)


def test_a_blob_lost_in_delivery_is_pushed_again_and_only_it(store):
    """The node may count a chunk delivered on a shallow receipt and never
    retry it (swarmfs docs/bee-push-sync-findings.md): the root stays
    unretrievable while the pusher reports it synced. Confirmation finds
    the missing blob, pushes it again directly from the local copy, and
    confirms on a later round; blobs that arrived are not resent."""
    remote = FakeRemote()
    datas = [bytes([i]) * 20 for i in range(8)]
    refs = [store.address(d) for d in datas]
    remote.lose = {refs[3], refs[5]}
    with Syncer(store, remote, fast_policy()) as syncer:
        root, _ = commit_blobs(store, *datas)
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)
        assert sorted(remote.direct) == sorted({refs[3], refs[5]})
        assert syncer.repaired == {refs[3]: 1, refs[5]: 1}


def test_a_small_sample_still_repairs_the_whole_root(store):
    """Only a quarter of a root's blobs are sampled; once one of them is
    missing, every blob of the root is checked, so a loss outside the
    sample is repaired too."""
    remote = FakeRemote()
    datas = [bytes([i]) * 20 for i in range(12)]
    refs = [store.address(d) for d in datas]
    remote.lose = set(refs)                    # all lost: the sample must hit
    with Syncer(store, remote, fast_policy(confirm_sample=0.25)) as syncer:
        root, _ = commit_blobs(store, *datas)
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)
        assert sorted(remote.direct) == sorted(refs)


def test_a_small_root_is_checked_whole(store):
    """A quarter of twelve blobs would be three; the sample never drops
    below MIN_CONFIRM_SAMPLE, so one lost blob of a small root is found
    every time, not one time in four."""
    remote = FakeRemote()
    datas = [bytes([i]) * 20 for i in range(12)]
    refs = [store.address(d) for d in datas]
    remote.lose = {refs[7]}
    with Syncer(store, remote, fast_policy(confirm_sample=0.25)) as syncer:
        root, _ = commit_blobs(store, *datas)
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)
        assert remote.direct == [refs[7]]


class _SlowRemote(FakeRemote):
    """Each stewardship check takes a while; records how many overlap."""

    def __init__(self, delay=0.05):
        super().__init__()
        self.delay, self.active, self.peak = delay, 0, 0
        self._lock = threading.Lock()

    def is_retrievable(self, ref):
        with self._lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
        time.sleep(self.delay)
        with self._lock:
            self.active -= 1
        return super().is_retrievable(ref)


@pytest.mark.parametrize("limit", [1, 8])
def test_checks_overlap_up_to_the_limit(store, limit):
    """Stewardship checks are mostly waiting, so they run
    `check_concurrency` at a time; one at a time made confirming a large
    root take most of an hour on a light node."""
    remote = _SlowRemote()
    datas = [bytes([i]) * 20 for i in range(40)]
    policy = fast_policy(confirm_sample=1.0, check_concurrency=limit)
    with Syncer(store, remote, policy) as syncer:
        root, _ = commit_blobs(store, *datas)
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)
    assert remote.peak == 1 if limit == 1 else 1 < remote.peak <= limit


class _SlowPushRemote(FakeRemote):
    """Each upload takes a while; records how many overlap."""

    def __init__(self, delay=0.03):
        super().__init__()
        self.delay, self.active, self.peak = delay, 0, 0
        self._gauge = threading.Lock()

    def push_blob(self, ref, data, deferred=True):
        with self._gauge:
            self.active += 1
            self.peak = max(self.peak, self.active)
        time.sleep(self.delay)
        with self._gauge:
            self.active -= 1
        super().push_blob(ref, data, deferred)


@pytest.mark.parametrize("limit", [1, 8])
def test_pushes_overlap_up_to_the_limit(store, limit):
    remote = _SlowPushRemote()
    datas = [bytes([i]) * 20 for i in range(30)]
    policy = fast_policy(push_concurrency=limit)
    with Syncer(store, remote, policy) as syncer:
        root, refs = commit_blobs(store, *datas)
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)
    assert set(refs) <= set(remote.blobs)
    assert remote.peak == 1 if limit == 1 else 1 < remote.peak <= limit


def test_concurrent_checks_still_repair_only_the_missing(store):
    remote = _SlowRemote(delay=0.01)
    datas = [bytes([i]) * 20 for i in range(30)]
    refs = [store.address(d) for d in datas]
    remote.lose = {refs[3], refs[17], refs[29]}
    # every blob checked: a sample of 16 of these 30 misses all three
    # losses about one time in eleven, which made this test flaky
    policy = fast_policy(confirm_sample=1.0, check_concurrency=8)
    with Syncer(store, remote, policy) as syncer:
        root, _ = commit_blobs(store, *datas)
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)
    assert sorted(remote.direct) == sorted(remote.lose)


def test_sample_zero_trusts_node_claims(store):
    remote = FakeRemote()
    remote.corrupt["never-fetched"] = b"x"  # fetch would fail if sampled
    policy = fast_policy(confirm_sample=0)
    with Syncer(store, remote, policy) as syncer:
        assert syncer.trusting_node_claims
        root, _ = commit_blobs(store, b"trusted")
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)


def test_evicted_blob_heals_by_verified_refetch(tmp_path):
    store = LocalStore(str(tmp_path / "s"), addressing="sha256",
                       max_bytes=10_000)
    remote = FakeRemote()
    with Syncer(store, remote, fast_policy()) as syncer:
        root, refs = commit_blobs(store, b"value" * 20)
        syncer.sync(timeout=WAIT)
        assert store.evict(1000) > 0
        assert not store.has_local(refs[0])
        assert store.get(refs[0]) == b"value" * 20   # healed from remote
        assert store.has_local(refs[0])              # and re-stored

        store.evict(1000)
        remote.corrupt[refs[0]] = b"forged bytes"
        with pytest.raises(BlobVerificationFailed):
            store.get(refs[0])
    store.close()


def test_push_ref_equality_assertion():
    """BeeRemote refuses a node whose returned reference diverges from the
    local one (the erasure-coding address-space fork)."""
    class LyingClient:
        def bytes_post(self, data, stamp, deferred=None, redundancy=None):
            return "ff" * 32

    remote = BeeRemote.__new__(BeeRemote)
    remote.client = LyingClient()
    remote.stamp = "aa" * 32
    ref = hashlib.sha256(b"data").hexdigest()
    with pytest.raises(BlobVerificationFailed, match="forked"):
        remote.push_blob(ref, b"data")


def test_push_names_the_level_that_keeps_the_local_reference():
    """Every push names its redundancy level, never the node's default (Bee's
    is 1, which codes a blob over one chunk and changes its reference): 1
    for a blob that fits one chunk, 0 above."""
    sent = []

    class RecordingClient:
        def bytes_post(self, data, stamp, deferred=None, redundancy=None):
            sent.append((len(data), redundancy))
            return hashlib.sha256(data).hexdigest()

    remote = BeeRemote.__new__(BeeRemote)
    remote.client = RecordingClient()
    remote.stamp = "aa" * 32
    for data in (b"x" * 100, b"x" * 4096, b"x" * 4097, b"x" * 10_000):
        remote.push_blob(hashlib.sha256(data).hexdigest(), data)
    assert sent == [(100, 1), (4096, 1), (4097, 0), (10_000, 0)]


def test_witness_carries_the_verify_fetches(store):
    """With a witness attached, confirmation's retrieve-and-verify goes
    through the independent endpoint, not the uploading node."""
    remote, witness = FakeRemote(), FakeRemote()
    fetched = []
    witness.fetch = lambda ref, _w=witness: (
        fetched.append(ref) or _w.blobs[ref])
    # the witness only "sees" what propagated: mirror pushes into it
    orig_push = remote.push_blob
    remote.push_blob = lambda ref, data, deferred=True: (
        orig_push(ref, data, deferred),
        witness.blobs.__setitem__(ref, data))[0]
    with Syncer(store, remote, fast_policy(), witness=witness) as syncer:
        root, refs = commit_blobs(store, b"a", b"b", b"c")
        syncer.sync(timeout=WAIT)
    assert set(fetched) == set(refs)  # every sampled fetch hit the witness


def test_unpropagated_blob_defers_confirmation_via_witness(store):
    """A witness that can't see the data yet (network propagation lag)
    blocks the confirmed rung; once it can, confirmation lands."""
    remote, witness = FakeRemote(), FakeRemote()  # witness.blobs stays empty
    with Syncer(store, remote, fast_policy(), witness=witness) as syncer:
        root, refs = commit_blobs(store, b"slow to spread")
        assert not store.wait_for(root, CONFIRMED, timeout=0.4)
        assert store.status().roots[root] == PUSHED  # on-node, not network
        witness.blobs.update(remote.blobs)           # "propagated"
        syncer.sync(timeout=WAIT)
        assert store.network_confirmed(root)


def test_read_only_remote_refuses_push():
    remote = BeeRemote.__new__(BeeRemote)
    remote.client, remote.stamp = None, None
    with pytest.raises(RuntimeError, match="read-only"):
        remote.push_blob("ab" * 32, b"data")


# -- triggers ------------------------------------------------------------------------


def test_pinned_bytes_trigger_overrides_debounce(tmp_path):
    store = LocalStore(str(tmp_path / "s"), addressing="sha256")
    remote = FakeRemote()
    policy = fast_policy(debounce=3600, max_staleness=3600,
                         pinned_bytes_limit=100)
    with Syncer(store, remote, policy):
        root, _ = commit_blobs(store, b"x" * 500)  # far over the byte limit
        assert store.wait_for(root, CONFIRMED, timeout=WAIT)
    store.close()


def test_debounce_defers_and_sync_overrides(store):
    remote = FakeRemote()
    with Syncer(store, remote, fast_policy(debounce=3600,
                                           max_staleness=3600)) as syncer:
        root, _ = commit_blobs(store, b"not yet")
        assert not store.wait_for(root, PUSHED, timeout=0.3)  # debounced
        syncer.sync(timeout=WAIT)                             # urgent wins
        assert store.network_confirmed(root)


def test_sync_timeout_names_last_error(store):
    remote = FakeRemote()
    remote.fail_after = 0
    with Syncer(store, remote, fast_policy()) as syncer:
        commit_blobs(store, b"stuck")
        with pytest.raises(TimeoutError, match="network down"):
            syncer.sync(timeout=0.4)


# -- live (gated) ---------------------------------------------------------------------

BEE = os.environ.get("SWARMFS_TEST_BEE")
WITNESS = os.environ.get("SWARMFS_TEST_WITNESS")  # a second node's API url


@pytest.mark.skipif(not (BEE and WITNESS),
                    reason="set SWARMFS_TEST_BEE and SWARMFS_TEST_WITNESS "
                           "(a second node — no gateway default: same-node "
                           "stewardship already checks the network). Two "
                           "ways to get one: SWARMFS_TEST_WITNESS="
                           "https://api.gateway.ethswarm.org (someone "
                           "else's node, nothing to install), or run your "
                           "own download-only one: scripts/witness-node.sh")
def test_live_witnessed_confirmation(tmp_path):
    """Optional belt-and-braces: confirmation's verify fetches through an
    independent second node. Not required for network proof — stewardship
    on the uploading node already asks the network peer-to-peer — this
    covers the distrusted-own-node scenario only.

    The witness needs no stamp, no funding and no trust: it only answers
    GET /bytes, and every byte it returns is hashed against the reference
    it was asked for, so a lying witness can only cause a false *negative*.
    That is what makes a public gateway a legitimate witness — and a
    reverse proxy in front of the uploading node an illegitimate one: it
    would serve the uploader's own copy and prove nothing.
    """
    pytest.importorskip("eth_hash")
    store = LocalStore(str(tmp_path / "wit"), addressing="swarm")
    remote = BeeRemote(BEE, stamp=os.environ.get("SWARMFS_TEST_STAMP",
                                                 "auto"))
    witness = BeeRemote(WITNESS, stamp=None)  # read-only, untrusted
    try:
        policy = fast_policy(direct_upload=True,  # push to network now
                             backoff_base=3, backoff_max=10)
        with Syncer(store, remote, policy, witness=witness) as syncer:
            root, refs = commit_blobs(
                store, b"witnessed confirmation " * 80)
            syncer.sync(timeout=240)  # worker retries while it propagates
            assert store.network_confirmed(root)
    finally:
        store.close()
        remote.close()
        witness.close()


# Bee's dispersed replicas of a root chunk are single-owner chunks under the
# address of the private key 0x01 00..00 (bee's pkg/replicas), their
# identifiers the root's address with its first byte replaced by 0, 1, ...
REPLICAS_OWNER = bytes.fromhex("dc5b20847f43d67928f49cd4f85d696b5a7617b5")


@pytest.mark.skipif(not (BEE and os.environ.get("SWARMFS_TEST_STAMP")),
                    reason="set SWARMFS_TEST_BEE and SWARMFS_TEST_STAMP")
def test_live_pushes_keep_local_references_at_the_named_level():
    """Measured on Bee 2.8.2 (2026-10-15): pushed with no level, a 10 KB blob
    came back coded (a different reference, so the push was refused as a
    fork); with the level named it keeps its local reference. A one-chunk
    blob at level 1 keeps its reference too, and the node holds the two
    copies of it that level 1 adds."""
    pytest.importorskip("eth_hash")
    from eth_hash.auto import keccak
    from swarmfs.splitter import content_address
    remote = BeeRemote(BEE, stamp=os.environ["SWARMFS_TEST_STAMP"])
    try:
        small, big = os.urandom(100), os.urandom(10_000)
        for data in (small, big):
            remote.push_blob(content_address(data).hex(), data, deferred=False)
        root = content_address(small)
        copies = [i for i in range(16)
                  if _node_has_chunk(keccak(bytes([i]) + root[1:] + REPLICAS_OWNER).hex())]
        assert len(copies) == 2
    finally:
        remote.close()


def _node_has_chunk(address):
    import urllib.request
    try:
        urllib.request.urlopen(f"{BEE}/chunks/{address}", timeout=30).read()
        return True
    except Exception:
        return False


@pytest.mark.skipif(not BEE, reason="set SWARMFS_TEST_BEE=<bee api url>")
def test_live_roundtrip_against_real_bee(tmp_path):
    pytest.importorskip("eth_hash")
    store = LocalStore(str(tmp_path / "live"), addressing="swarm")
    remote = BeeRemote(BEE, stamp=os.environ.get("SWARMFS_TEST_STAMP",
                                                 "auto"))
    try:
        with Syncer(store, remote, fast_policy()) as syncer:
            root, refs = commit_blobs(
                store, b"localstore live test " * 100, b"second blob")
            syncer.sync(timeout=180)
            assert store.network_confirmed(root)
            store.evict(10**9)
            assert store.get(refs[0]).startswith(b"localstore live test")
    finally:
        store.close()
        remote.close()

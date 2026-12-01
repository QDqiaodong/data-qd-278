# Copy-on-write block volume

`Volume` stores fixed-size logical blocks over a file image fixed at `slots * slot_size` bytes. Compressed blocks may occupy fewer contiguous slots. A write places new bytes in unused slots, syncs the image, then commits the live mapping. `snapshot(name)` pins the current mapping as a read-only root. Dropping a snapshot permits its extents to be reused when no root references them. `layout()` reports occupied slot intervals, counting shared allocations once. A fragmented or full image raises `NoSpace` without writing.

SQLite metadata and the image must stay together and are owned by the volume. Each operation locks metadata for the full access, including image reads. Writes require a fresh run before replacing the old mapping. Layout measures slots in the image, independent of the host filesystem sparse allocation size. Examples use synthetic byte patterns and temporary volumes.

## Reserving contiguous capacity

`reserve(name, slots, move_limit=...)` reserves a contiguous run of image slots for a later batch commit and returns `(start, slots)`. Names are 1–64 ASCII letters, digits, dots, underscores or hyphens, with at most 32 reservations held at once. If a long-enough free run exists, the lowest one is taken and no data moves. Otherwise the volume relocates extents — preserving their relative order, never crossing existing reservations, moving at most `move_limit` slots in total — to open a run. If no plan fits the budget (or 32 reservations are already held), it raises `NoSpace` and leaves content, layout, reservations and image bytes untouched. Repeating the same name and size returns the original position without moving anything; a different size for the same name is a `ValueError`. `reservation(name)` returns the live `(start, slots)` pair, `cancel_reservation(name)` releases it, and both raise `KeyError` for unknown names. Plain `write` never allocates reserved slots, so it can raise `NoSpace` while reservations hold every free slot. The reservation entry points support volumes up to 512 slots with logical blocks up to 1 MiB.

`write_reserved(name, [(block, body), ...])` places 1–8 blocks from the reservation start in list order, syncs the image, then publishes every `live` mapping at once and consumes the reservation, releasing any leftover slots. Block numbers and complete `bytes` bodies follow `write`'s validation and compression; a batch whose encoded blocks exceed the reserved slots raises `ValueError` without changing anything. Snapshots keep their old data.

Both operations work inside the fixed image; the only extra data file is `volume.reloc` (at most one `block_size`), staging one extent during a move. If the process dies mid-move or mid-commit, the next operation on any instance — including ones already open — finishes the interrupted move from `volume.reloc` before serving. An unpublished reservation simply never appears, and an unpublished batch leaves `live` and the reservation untouched, so the recovery pattern is: reopen and issue the same calls again. `reserve` with the same name and size is idempotent, and `write_reserved` may be reissued with the same batch until it publishes.

```python
from volume import NoSpace, Volume

volume = Volume(folder, blocks=4, block_size=32, slot_size=16, slots=7)
volume.write(0, b'A' * 32)
volume.write(1, bytes(range(32)))
volume.write(2, b'C' * 32)
volume.write(3, bytes(range(32, 64)))
volume.write(1, b'D' * 32)
volume.write(3, b'E' * 32)          # free slots are now scattered singles/pairs

try:
    volume.reserve('batch', 3, move_limit=0)
except NoSpace:
    # No contiguous run without moving data; nothing changed, so retry
    # allowing the volume to relocate up to 1 slot of extents.
    start, slots = volume.reserve('batch', 3, move_limit=1)

try:
    volume.write(2, b'z' * 32)        # NoSpace: the reservation holds the free slots
except NoSpace:
    pass

volume.write_reserved('batch', [(1, b'F' * 32), (2, bytes(range(32)))])
# After a crash at any point, reopen and repeat the same reserve/write_reserved
# calls: the reservation is still there until the batch is published.
```

## Writable forks and conditional publishing

`fork(name, *, base='live')` opens a writable branch pinned to the current `live` or to a read-only snapshot. Names share the root namespace and follow the reservation name rules; `live` is reserved. The fork fixes its baseline at creation time: later `live` writes, or deletion of the base snapshot, never change the unmodified blocks the fork sees or the baseline used when publishing — the branch holds its own baseline references and needs no extra image slot to create. At most eight forks may exist at once; each fork may trial-write eight distinct blocks and register eight distinct read preconditions. These entry points support volumes of at most 512 image slots, 1 MiB logical blocks and 4096 logical blocks. Older volumes open as before; the limits only gate the fork entries.

`write(block, body, root=name)` trial-writes a block on the fork using the same whole-block validation, compression and healthy-space copy-on-write contract as an ordinary `write`; writing an existing read-only snapshot is a `ValueError` and an unknown root is a `KeyError`. Re-writing a block already trialled does not consume another slot of the eight-block allowance. `read(block, root=name)` returns the fork's current value (its trial write, else the fixed baseline, else a hole), never a later `live` value. `discard_fork(name)` abandons the branch and releases both its trial extents and its baseline references; `drop` still removes only read-only snapshots and rejects fork names. Forks and baselines survive reopenings, while existing reservations still fulfill only `live` writes.

`watch_fork(name, block)` returns the block's **fixed baseline** even when the block was trial-written, and registers a read precondition: publishing requires the whole logical content of that `live` block to still equal the baseline (a hole is a full block of zeros). Repeating a watch on the same block returns the same value and uses one slot of the allowance; a failed read raises the ordinary read error and registers nothing.

`publish_fork(name, *, fault=None)` checks every precondition, merges every trial block and consumes the fork in one publish, leaving every other `live` block at its current value. Per trial block the bytes are compared three ways against the fixed baseline, the fork value and the current `live`: bytes the fork never changed keep their `live` value, bytes the fork changed (including bytes both sides changed to the same value) take the new value, and a baseline byte that the two sides changed to different values is a conflict. A watched block conflicts whenever its whole `live` content differs from the baseline, even if the byte changes could otherwise merge. Judgements use logical content, so equal rewrites or physical extent moves never conflict. If any readable data shows a conflict the call raises `ForkConflict` (a `ValueError` subclass) whose `.blocks` is the ascending, deduplicated tuple of conflicting logical blocks; the fork, preconditions, image bytes, `live`, snapshots and reservations are all left exactly as they were, so the maintainer can refresh its inputs and retry.

Slot pressure cannot leak a half-published group. A merged result equal to a verified version of the same block may keep or share that mapping at zero slot cost. Otherwise the result is encoded like a `write` and placed in a run that was healthy, unoccupied and unreserved when the publish began; one publish may additionally reuse, for at most a single block, the `live` extent it is replacing — only when nothing else (no snapshot, fork or fixed baseline) references it, it is healthy, and the new encoding fits its width. If no arrangement fits the whole batch the call raises `NoSpace` without changing anything, distinct from the read/write/sync errors that surface as `IOError`/`RetiredMedia`. The image length never changes; the only extra durable staging is at most one logical block, held in `volume.publish` (or the existing staging slot). A process exiting after the new bytes are durable but before the decision takes effect is reopened to the old view with the original fork still publishable — reissue the identical call; an exit after the durable decision reopens to the fully published group, and publishing the consumed name again raises `KeyError`.

```python
from volume import ForkConflict, NoSpace, Volume

volume = Volume(folder, blocks=4096, block_size=32, slot_size=16, slots=11)
volume.write(0, block_zero)
volume.snapshot('base')
volume.fork('fix', base='base')          # pinned even if 'base' is dropped later
volume.write(0, trial_zero, root='fix')  # trial changes use ordinary COW slots
volume.watch_fork('fix', 2)              # publish only if live block 2 is unchanged

try:
    volume.publish_fork('fix')
except ForkConflict as conflict:
    print('conflicting blocks:', conflict.blocks)
    # Nothing was published: inspect the conflicts, discard or keep the fork,
    # and retry once the foreground traffic and baseline are reconciled.
except NoSpace:
    # Free a reference (drop a snapshot / finish a reservation) and reissue;
    # image, live and the fork are all unchanged, so the same call is valid.
    pass
# After a crash at either fault point, reopen and call publish_fork('fix')
# again: an undecided publish resumes the old view, a decided one resumes the
# fully merged live with the fork already consumed.
```

## Retiring bad media and rebuilding it

A media alert names physical slots inside `volume.img` (zero-based, one slot per `slot_size` bytes). `retire_slots(slots)` records 1–512 distinct slots as permanently bad. The record lives in the SQLite metadata, so it survives reopenings and the process being killed; re-reporting an already retired slot is harmless, and the image bytes, mappings and snapshots are never deleted. `retired_slots()` returns the ascending tuple of retired slots.

Retirement isolates rather than erases. Any mapped extent touching a retired slot raises `RetiredMedia` (an `IOError` subclass) when read through **any** root, including snapshots whose bytes still verify, while hole reads still return zeros and healthy extents keep their ordinary digest checks. Plain `write`, defragmentation and reservations can never land on a retired slot: retired slots, and extents that touch one, act as boundaries that `reserve` cannot cross or move across. A reservation that overlaps a retired slot keeps its reported coordinates and can still be cancelled, and a same-name same-size `reserve` still returns it, but `write_reserved` raises `RetiredMedia` even when the batch would only touch the healthy part. A plain `write` can still remap the live block onto a healthy run; snapshot references stay retired until rebuilt.

`rebuild_media(extents, reservations, *, replacements=None, new_slot_limit, fault=None)` repairs whole physical extents for every root and logical block referencing them, and relocates damaged reservations to healthy runs of the same width. `extents` (at most 8) are current extent starts and `reservations` (at most 4) are reservation names; every selected item must currently touch a retired slot. Each damaged extent needs a trusted source: another physical extent holding the same content whose actual bytes are read and fully decoded (the damaged extent's own other references do not count), or a complete `replacements` body keyed by the extent start whose digest must match the stored one. Verified in-image copies can be shared at zero slot cost; otherwise the trusted body is encoded exactly like `write` into a fresh, contiguous, previously free and unreserved healthy extent. `new_slot_limit` caps only those freshly written extents (relocated reservations and shared copies are free). All repointed references and reservation positions publish in one transaction, so a failed or interrupted call leaves the image, mapping and reservations exactly as they were; retrying with the same arguments is always valid. If no trusted source exists the call raises `RetiredMedia`; if no placement fits the sources, healthy-slot rules and budget together, it raises `NoSpace`. These entry points support volumes of at most 512 slots with logical blocks up to 1 MiB; older volumes gain the feature on open without rebuilding the image.

```python
from volume import NoSpace, RetiredMedia, Volume

volume = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=20)
volume.write(0, body)                  # extent occupies slots 0-1
volume.write(1, body)                  # a second physical copy at slots 2-3
volume.write(2, other_body)            # unique block at slots 4-5
volume.retire_slots([0, 4])            # alert: slots 0 and 4 are bad

# Reading any root through a damaged extent is isolated immediately.
try:
    volume.read(0)
except RetiredMedia:
    pass
volume.read(1)                         # the healthy copy still serves

# Slot 0 has a verified in-image copy (shared, zero new slots); slot 4 needs
# an external, digest-checked replacement written into healthy free slots.
volume.rebuild_media(
    [0, 4], [],
    replacements={4: other_body},
    new_slot_limit=2,
)
volume.read(0)                         # repointed onto the verified copy
volume.read(2)                         # served from the fresh healthy extent

# What to do when a later repair cannot complete right now:
volume.retire_slots([10])             # a slot of some other mapped extent
try:
    volume.rebuild_media([10], [], new_slot_limit=2)
except RetiredMedia:
    # No verified copy and no replacement: keep serving everything else,
    # restore a trusted backup of this logical block, then retry with it in
    # replacements. The retired slots stay excluded in the meantime.
    pass
except NoSpace:
    # Free or relocate healthy data (or raise new_slot_limit) and retry;
    # nothing was published, so the same call is safe to reissue.
    pass
```

If a process dies at the `fault("after_rebuild_sync")` point, the new bytes are already synced into free slots but nothing references them yet: both the still-open instance and a reopened one keep enforcing the retired reads and the unfulfillable old reservation, and an identical retry completes the publish. Bytes written into not-yet-referenced slots simply remain unused.

## Protecting a read-only snapshot against one segment fault

A checkpoint snapshot can be given **revocable single-segment fault protection**: after one physical extent is retired or fails its byte check, `Volume.read(block, root=name)` still returns the protected block's original bytes from material the protection itself holds and verifies, while ordinary reads keep their old errors. When the original is healthy, reads still take the ordinary `Volume.read` path directly.

`protect_snapshot(name, blocks, *, extra_slot_limit, fault=None)` registers protection for 1–8 distinct, in-range logical block numbers supplied as a list or tuple. `name` must be an existing read-only snapshot following the snapshot naming rules: malformed names, `live` and fork/baseline names raise `ValueError`, while a well-formed but absent name raises `KeyError`. The entry supports volumes with at most 4096 logical blocks, 512 slots and 1 MiB logical blocks; at most four snapshots may be protected at once, and a fifth new registration raises `NoSpace`. `extra_slot_limit` is an integer from 0 to the volume slot count and caps the slots this call newly occupies. On success it returns the ascending tuple of protected block numbers. Calling it again with the same snapshot and the same block set returns the original tuple and keeps the existing protection; the same name with a different block set raises `ValueError` until `unprotect_snapshot(name)` or `drop(name)` clears the registration.

During establishment every mapped selected block is actually read and digest-checked through the same retirement isolation and full-decode verification as `read`, so a retired or corrupt trusted original raises the same `RetiredMedia`/`IOError`; a hole reads as zero and registers no material or slots. For the single-segment promise, each distinct non-hole content receives one redundancy copy on a physical segment outside **all** selected original segments. The call first reuses a healthy, actually verified in-image extent carrying the same content digest — including an extent held by another protection — and records its own reference, so the segment stays held even when the ordinary root that originally owned it is overwritten or deleted. If no such outside copy exists, the missing body is encoded exactly like `write` (compression when it helps) and packed into runs that were unallocated, unreserved and unretired when the call began; the new extents' slot spans are charged against `extra_slot_limit`. The call must succeed when every non-hole content already has an outside verified copy, or when the initial free runs plus the budget can place all missing copies; otherwise it raises `NoSpace`. The plan explicitly enumerates the loss of each material segment; the resulting two-independent-segments layout lets every protected block survive any one segment failure. On any parameter, trusted-original, quota or capacity rejection the image bytes and protection state remain exactly as before; real image read/write/sync failures propagate as `OSError`/`IOError`, distinct from `NoSpace`.

Protection-held occupancy is included in `layout()` and deduplicated by `(start, span)`. Every existing allocator counts it: plain `write`, `reserve` and its defragmentation, `write_reserved`, `rebuild_media` and fork publishing all treat protection intervals as occupied. Protection materials are fixed at their physical addresses, so reservation defragmentation treats them as uncrossable boundaries and never moves them; a protected snapshot's own original extents may still be relocated by defrag and are remapped through the usual mapping update. Retirement records keep their original persistence and isolation rules.

For a faulted read, the snapshot's ordinary mapping is tried first. On a retirement or detectable media check error for a registered block, each held material is checked for retirement overlap and then fully decoded and verified against the snapshot block's original digest; every participating material must pass its own health and integrity check. The first trustworthy body is returned. Recovery only delivers bytes: the image, mappings, layout and retirement records are unchanged, and `rebuild_media` can still be arranged afterwards. If no held material can be trusted, the **original** read error is re-raised. Unprotected blocks and roots — including `live` and other snapshots referencing the same bad segment — retain the previous query and read errors. A fault over several segments still recovers whenever a trusted material survives.

`snapshot_protection(name)` returns the actually registered ascending block tuple, or `()` when the snapshot has no protection. `unprotect_snapshot(name)` removes the protection and is repeatable (it returns the released tuple, or `()`); afterwards reads follow the original rules and the newly held slots are free again, while segments still referenced by ordinary mappings or other protections remain occupied. `drop(name)` deletes the snapshot and its protection together; recreating the same name later starts with no protection. The snapshot identity and geometry checks for these two query/release entries match the establish entry.

The publish protocol has one interruption point. After every new redundancy extent is written, flushed and fsynced (and read back and verified) but before the protection registration transaction commits, an optional `fault` hook is invoked as `fault('before_protection_publish')`; the hook may exit the process (the crash tests use `os._exit`), and reentrancy is not required. On the next access — from an instance already open before the exit or from a freshly reopened one — the whole protection is still unregistered, `snapshot_protection(name)` is `()`, `layout()` shows no protection occupancy, and the original roots and slot allocation work normally; bytes previously written into unreferenced empty slots may remain and are reused or overwritten by the retry. The caller's continuation is the same recovery pattern as the other staged operations: reopen if needed and reissue the identical `protect_snapshot` call; a successful registration is durable across reopenings.

```python
# Runnable example: run from the project directory with
#     python3 -B protect_readme_example.py
import hashlib
import tempfile

from volume import NoSpace, RetiredMedia, Volume

A = hashlib.sha256(b'checkpoint/A').digest()
B = hashlib.sha256(b'checkpoint/B').digest()

with tempfile.TemporaryDirectory() as folder:
    v = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=12)
    v.write(0, A)
    v.write(1, B)
    v.snapshot('checkpoint')
    v.snapshot('ordinary')
    v.write(2, A)          # witness keeps second physical copies of A and B
    v.write(3, B)
    v.snapshot('witness')
    v.write(2, b'w' * 32)  # live moves on to new one-slot extents
    v.write(3, b'x' * 32)
    with v.image.open('r+b') as f:  # corrupt the B copy still held by witness
        f.seek(6 * 16)
        f.write(b'Z' * 32)

    try:
        v.protect_snapshot('checkpoint', [0, 1], extra_slot_limit=0)
    except NoSpace:
        # B has no verified copy outside its original segment and only two
        # healthy free slots remain. Nothing was changed: raise the budget
        # (or free slots) and reissue the same call.
        pass
    assert v.snapshot_protection('checkpoint') == ()

    assert v.protect_snapshot(
        'checkpoint', [0, 1], extra_slot_limit=2) == (0, 1)
    assert (10, 2) in v.layout()      # B's fresh redundancy occupies slots 10-11

    v.retire_slots([0])               # one slot of A's original segment is bad
    assert v.read(0, root='checkpoint') == A   # restored from held material
    for root in ('live', 'ordinary'):
        try:
            v.read(0, root=root)
        except RetiredMedia:
            pass                      # unprotected roots keep the original error
        else:
            raise AssertionError(root)

    v.unprotect_snapshot('checkpoint')  # release the held redundancy slots
    assert v.snapshot_protection('checkpoint') == ()
    assert v.reserve('freed', 2, move_limit=0) == (10, 2)
    try:
        v.read(0, root='checkpoint')
    except RetiredMedia:
        pass                            # the damaged original is visible again
```

`protect_demo.py` runs this same arrangement with printed output, including the zero-budget refusal and the capacity recovered after unprotect. `test_protection.py` covers the full acceptance matrix, including the independent-process exit at `before_protection_publish` (verified from both the pre-existing and a reopened `Volume`), retry across reopenings, and a `rebuild_media` construction where the two protected blocks of one snapshot share a single original segment.

## Copying snapshots between volumes with a delta

`export_delta(base, target, sink, *, fault=None)` streams the logical blocks that differ between two read-only snapshots as one self-describing binary package, and `apply_delta(source, *, fault=None)` decides whether to adopt it. Names must be existing snapshots; a missing name is a `KeyError` while `live`, a fork or a malformed name is a `ValueError`. Both snapshots' logical versions are fixed before the first byte is emitted, so deleting or recreating either name mid-stream cannot change what is sent. Equality is whole-block content, so a hole and an explicitly stored zero block are the same. Only differing blocks appear: a zero target block is a bodiless record, any other block carries its whole verified, uncompressed bytes. Both calls return the target checkpoint id as lowercase hex.

The package uses big-endian fields: a header `struct.pack('>8sIII32s32s', b'COWDLT1\0', blocks, block_size, record_count, base_id, target_id)`, then ascending records `struct.pack('>IB', block, kind)` with `kind=0` (zero target, no body) or `kind=1` plus one full block, and finally a 32-byte SHA-256 of every preceding stream byte, after which the stream must end. The checkpoint id is `SHA-256(pack('>II', blocks, block_size) + concatenated per-block SHA-256 of each block's content)`, holes hashing the full zero block; it names only logical content, never snapshot names, layout or paths. Each volume may hold at most 4096 logical blocks, 512 slots and 1 MiB blocks, and a package at most 32 change records; beyond that a `ValueError` is raised and an over-large export writes nothing.

`sink.write(bytes)` may short-write: any positive count is honored, and zero progress or an I/O error fails the transfer. `source.read(n)` may likewise return fewer bytes, and `b''` means EOF, so a real file object or `io.BytesIO` both work directly. The volume lock is never held during `write`/`read`, so the source volume keeps cleaning up snapshots and the destination keeps accepting ordinary writes while the stream is in flight. Only one export or import may own a volume at a time; a second overlapping request raises `DeltaBusy`, while reads and writes never wait for the transfer to finish. When a `fault` is supplied, export calls it as `fault('after_delta_record', block)` after each record has fully reached the sink (and before the next record or trailer), and apply calls it as `fault('before_delta_activate')` once the new bytes are durable but before the mapping swap.

`apply_delta` collects and checksums the entire stream before taking the volume lock. A format or checksum problem (bad magic, geometry, non-ascending or duplicate blocks, truncation, trailing bytes, digest mismatch) is a `DeltaFormatError`; when the package's `base_id` differs from the current `live` — including because a local write landed during reception — it raises `DeltaBaseMismatch` whose `.current` is the live id in hex. On a matching base, a record that would not actually change logical content is rejected, and the received records must recompute to the advertised `target_id`, else `DeltaFormatError`. An empty package succeeds only against its own base. After a successful non-empty apply, re-delivering the same package compares against the new live and raises `DeltaBaseMismatch` like any stale base.

When the base matches, every retained local block is actually read and digest-checked (a stored digest alone never stands in for that read), while blocks the delta replaces need no read. New non-zero bodies are encoded like `write` (compressed when smaller) and packed into healthy, unreserved, unoccupied free runs, all arranged before any image byte changes; if no arrangement fits, `NoSpace` is raised and neither image bytes nor mappings change, keeping real I/O errors distinct. Zero records drop the corresponding `live` mapping. The new extents are synced, then every `live` mapping changes in one transaction; other snapshots, forks, reservations and retired slots keep their usual rules. A crash after the sync but before the swap leaves the old `live` fully readable: the next access — from a reopened instance or one already open — forgets the dead transfer's occupancy and staging, and re-delivering the same package completes the target. Durable staging stays in the volume's own directory (`volume.delta`, at most `32 * block_size + 4096` bytes) and a single package of 32 one-MiB bodies stays within a 16 MiB Python peak.

```python
from volume import DeltaBaseMismatch, DeltaFormatError, Volume

package, source_folder, backup_folder = 'package.bin', 'source-volume', 'backup-volume'

source = Volume(source_folder, blocks=8, block_size=32, slot_size=16, slots=24)
source.write(0, b'A' * 32)
source.write(1, b'B' * 32)
source.write(2, b'C' * 32)
source.snapshot('base')
source.write(0, bytes(range(32)))
source.write(1, bytes(32))
source.write(3, bytes(range(64, 96)))
source.snapshot('target')
with open(package, 'wb') as sink:
    target_id = source.export_delta('base', 'target', sink)

# A second volume with its own physical layout, already at the source's base.
backup = Volume(backup_folder, blocks=8, block_size=32, slot_size=8, slots=40)
backup.write(0, b'A' * 32)
backup.write(1, b'B' * 32)
backup.write(2, b'C' * 32)
try:
    with open(package, 'rb') as source_stream:
        assert backup.apply_delta(source_stream) == target_id
except DeltaBaseMismatch as stale:
    # A local write moved live away from the package's base; do not guess.
    # Re-export from the current live, or reconcile the local write and retry
    # the same package once live matches the recorded base again.
    print('stale base, live is now', stale.current)
except DeltaFormatError as bad:
    # Truncated or corrupt package: the image is untouched; send it again.
    print('bad package:', bad)
# On a crash after sync but before the swap, reapply the same package; the
# old live stayed readable and the dead transfer's occupancy is reclaimed.
```

The example in `demo.py` runs the same two-volume copy end to end.

Python 3.9+ with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B protect_demo.py
```

```text
Old=b'A' live=0001 layout=((0, 1), (1, 2))
Write refused: no contiguous run of 2 slots; image=64 bytes
Delta copied blocks 0, 1, 3 -> target id 1b9ad4d3...
```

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

Python 3.9+ with the standard library.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

```text
Old=b'A' live=0001 layout=((0, 1), (1, 2))
Write refused: no contiguous run of 2 slots; image=64 bytes
```

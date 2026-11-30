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

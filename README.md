# Copy-on-write block volume

`Volume` stores fixed-size logical blocks over a file image fixed at `slots * slot_size` bytes. Compressed blocks may occupy fewer contiguous slots. A write places new bytes in unused slots, syncs the image, then commits the live mapping. `snapshot(name)` pins the current mapping as a read-only root. Dropping a snapshot permits its extents to be reused when no root references them. `layout()` reports occupied slot intervals, counting shared allocations once. A fragmented or full image raises `NoSpace` without writing.

SQLite metadata and the image must stay together and are owned by the volume. Each operation locks metadata for the full access, including image reads. Writes require a fresh run before replacing the old mapping. Layout measures slots in the image, independent of the host filesystem sparse allocation size. Examples use synthetic byte patterns and temporary volumes.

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

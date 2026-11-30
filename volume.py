"""Copy-on-write block mapping over a size-capped raw image."""

import fcntl
import os
import re
import sqlite3
import zlib
from contextlib import closing, contextmanager, suppress
from hashlib import sha256
from pathlib import Path


class NoSpace(RuntimeError):
    pass


_RESERVATION_NAME = re.compile(r'[A-Za-z0-9._-]{1,64}\Z')
MAX_RESERVATIONS = 32
MAX_RESERVATION_SLOTS = 512
MAX_RESERVATION_BLOCK = 2 ** 20


class Volume:
    def __init__(self, folder, *, blocks, block_size, slot_size, slots):
        if (any(type(n) is not int or n <= 0 for n in (blocks, block_size, slot_size, slots))
                or block_size % slot_size or slots > (2**63 - 1) // slot_size):
            raise ValueError('invalid block geometry')
        root = Path(folder)
        root.mkdir(exist_ok=True)
        self.image = root / 'volume.img'
        self._metadata = root / 'volume.sqlite'
        self._reloc = root / 'volume.reloc'
        self._lockfile = root / 'volume.lock'
        self._blocks, self._block_size, self._slot_size, self._slots = blocks, block_size, slot_size, slots
        with self._locked():
            with self._transaction() as db:
                db.execute('CREATE TABLE IF NOT EXISTS geometry (id INTEGER PRIMARY KEY, blocks, block_size, slot_size, slots)')
                config = (blocks, block_size, slot_size, slots)
                saved = db.execute('SELECT blocks, block_size, slot_size, slots FROM geometry WHERE id = 1').fetchone()
                if saved is None:
                    if not self.image.exists():
                        with self.image.open('xb') as file:
                            file.truncate(slots * slot_size)
                            os.fsync(file.fileno())
                    db.execute('INSERT INTO geometry VALUES (1,?,?,?,?)', config)
                elif saved != config:
                    raise ValueError('geometry differs from stored image')
                if self.image.stat().st_size != slots * slot_size:
                    raise IOError('backing image length differs from geometry')
                db.execute('CREATE TABLE IF NOT EXISTS roots (name TEXT PRIMARY KEY)')
                db.execute("INSERT OR IGNORE INTO roots VALUES ('live')")
                db.execute('''CREATE TABLE IF NOT EXISTS mapping (
                    root TEXT REFERENCES roots(name) ON DELETE CASCADE, logical INTEGER, start INTEGER,
                    span INTEGER, length INTEGER, packed INTEGER, digest BLOB, PRIMARY KEY (root, logical))''')
                db.execute('CREATE TABLE IF NOT EXISTS reservations (name TEXT PRIMARY KEY, start INTEGER, slots INTEGER)')
                db.execute('''CREATE TABLE IF NOT EXISTS reloc_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1), src INTEGER, dst INTEGER, span INTEGER, length INTEGER)''')
            self._recover()

    @contextmanager
    def _locked(self):
        """Serialize every operation across processes with an empty lock file."""
        with self._lockfile.open('a') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock, fcntl.LOCK_UN)

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self._metadata)) as db, db:
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('BEGIN IMMEDIATE')
            yield db

    def _recover(self):
        """Complete a move interrupted mid-publish, or drop its stale staging file.

        Runs in its own transaction so a later failure of the calling
        operation cannot roll back the recovery while the filesystem side
        (image bytes, staging file) has already moved on.
        """
        recovered = False
        with self._transaction() as db:
            row = db.execute('SELECT src, dst, span, length FROM reloc_state WHERE id = 1').fetchone()
            if row is not None:
                src, dst, span, length = row
                try:
                    staged = self._reloc.read_bytes()
                except FileNotFoundError as error:
                    raise IOError('interrupted move is missing its staging file') from error
                if len(staged) < length:
                    raise IOError('interrupted move staging file is truncated')
                with self.image.open('r+b') as file:
                    file.seek(dst * self._slot_size)
                    file.write(staged[:length])
                    file.flush()
                    os.fsync(file.fileno())
                db.execute('UPDATE mapping SET start = ? WHERE start = ? AND span = ?', (dst, src, span))
                db.execute('DELETE FROM reloc_state WHERE id = 1')
                recovered = True
        if recovered or self._reloc.exists():
            with suppress(OSError):
                self._reloc.unlink()

    def _block(self, block):
        if type(block) is not int or not 0 <= block < self._blocks:
            raise ValueError('logical block out of bounds')

    @staticmethod
    def _extents(db):
        return tuple(db.execute('SELECT DISTINCT start, span FROM mapping ORDER BY start'))

    @staticmethod
    def _reservations(db):
        return tuple(db.execute('SELECT start, slots FROM reservations ORDER BY start'))

    def _free_runs(self, extents, reservations):
        cursor = 0
        for start, width in sorted(extents + reservations):
            if start > cursor:
                yield cursor, start - cursor
            cursor = max(cursor, start + width)
        if cursor < self._slots:
            yield cursor, self._slots - cursor

    def layout(self):
        """Occupied extents as (first slot, number of slots), shared extents counted once."""
        with self._locked():
            self._recover()
            with self._transaction() as db:
                return self._extents(db)

    def _allocate(self, db, span):
        for start, length in self._free_runs(self._extents(db), self._reservations(db)):
            if length >= span:
                return start
        raise NoSpace(f'no contiguous run of {span} slots')

    def write(self, block, body):
        self._block(block)
        if not isinstance(body, bytes) or len(body) != self._block_size:
            raise ValueError('write requires one complete logical block')
        compressed = zlib.compress(body)
        packed = len(compressed) < len(body)
        data = compressed if packed else body
        span = (len(data) + self._slot_size - 1) // self._slot_size
        with self._locked():
            self._recover()
            with self._transaction() as db:
                start = self._allocate(db, span)
                with self.image.open('r+b') as file:
                    file.seek(start * self._slot_size)
                    file.write(data)
                    file.flush()
                    os.fsync(file.fileno())
                db.execute("REPLACE INTO mapping VALUES ('live',?,?,?,?,?,?)",
                           (block, start, span, len(data), int(packed), sha256(body).digest()))

    def read(self, block, *, root='live'):
        self._block(block)
        with self._locked():
            self._recover()
            with self._transaction() as db:
                if db.execute('SELECT 1 FROM roots WHERE name = ?', (root,)).fetchone() is None:
                    raise KeyError(root)
                entry = db.execute('SELECT start,length,packed,digest FROM mapping WHERE root = ? AND logical = ?',
                                   (root, block)).fetchone()
                if entry is None:
                    return bytes(self._block_size)
                start, length, packed, digest = entry
                with self.image.open('rb') as file:
                    file.seek(start * self._slot_size)
                    data = file.read(length)
                try:
                    body = zlib.decompress(data) if packed else data
                except zlib.error as error:
                    raise IOError('corrupt backing extent') from error
                if len(body) != self._block_size or sha256(body).digest() != digest:
                    raise IOError('corrupt backing extent')
                return body

    def snapshot(self, name):
        if not isinstance(name, str) or not name or name == 'live':
            raise ValueError('invalid snapshot name')
        with self._locked():
            self._recover()
            with self._transaction() as db:
                db.execute('INSERT INTO roots VALUES (?)', (name,))
                db.execute("INSERT INTO mapping SELECT ?,logical,start,span,length,packed,digest FROM mapping WHERE root = 'live'", (name,))

    def drop(self, name):
        if name == 'live':
            raise ValueError('cannot drop the active volume')
        with self._locked():
            self._recover()
            with self._transaction() as db:
                if not db.execute('DELETE FROM roots WHERE name = ?', (name,)).rowcount:
                    raise KeyError(name)

    def _check_reservable(self):
        if self._slots > MAX_RESERVATION_SLOTS or self._block_size > MAX_RESERVATION_BLOCK:
            raise ValueError('volume geometry exceeds reservation support')

    def reserve(self, name, slots, *, move_limit, fault=None):
        """Reserve a contiguous run of slots, defragmenting within move_limit if needed."""
        self._check_reservable()
        if not isinstance(name, str) or not _RESERVATION_NAME.fullmatch(name):
            raise ValueError('invalid reservation name')
        if type(slots) is not int or not 1 <= slots <= self._slots:
            raise ValueError('invalid reservation size')
        if type(move_limit) is not int or not 0 <= move_limit <= self._slots:
            raise ValueError('invalid move limit')
        with self._locked():
            self._recover()
            with self._transaction() as db:
                row = db.execute('SELECT start, slots FROM reservations WHERE name = ?', (name,)).fetchone()
                if row is not None:
                    if row[1] != slots:
                        raise ValueError('reservation exists with a different size')
                    return row[0], row[1]
                if db.execute('SELECT COUNT(*) FROM reservations').fetchone()[0] >= MAX_RESERVATIONS:
                    raise NoSpace('reservation limit reached')
                extents = self._extents(db)
                reservations = self._reservations(db)
                plan = None
                for start, length in self._free_runs(extents, reservations):
                    if length >= slots:
                        plan = (0, start, ())
                        break
                if plan is None:
                    plan = self._plan_defrag(extents, reservations, slots)
                if plan is None or plan[0] > move_limit:
                    raise NoSpace(f'no contiguous run of {slots} slots')
                cost, gap, moves = plan
                if not moves:
                    db.execute('INSERT INTO reservations VALUES (?,?,?)', (name, gap, slots))
                    return gap, slots
            for src, dst, span in moves:
                self._move_extent(src, dst, span, fault)
            with self._transaction() as db:
                db.execute('INSERT INTO reservations VALUES (?,?,?)', (name, gap, slots))
            return gap, slots

    def _plan_defrag(self, extents, reservations, need):
        """Cheapest (gap, moves) opening a run of need slots, or None.

        Extents keep their relative order and stay inside the segment bounded
        by the neighbouring reservations. For a gap at g and a split after m
        extents, the left group must fit before g and the right group after
        g + need; each side's minimum moved width is a small knapsack-style
        DP over which extents stay put.
        """
        segments = []
        cursor = 0
        for start, width in sorted(reservations):
            segments.append((cursor, start))
            cursor = start + width
        segments.append((cursor, self._slots))
        inf = float('inf')
        size = self._slots + 1
        best = None
        for seg_start, seg_end in segments:
            seg_ext = [(s, w) for s, w in extents if seg_start <= s and s + w <= seg_end]
            count = len(seg_ext)
            if seg_end - seg_start - sum(w for _, w in seg_ext) < need:
                continue
            starts = [s for s, _ in seg_ext]
            widths = [w for _, w in seg_ext]
            # f_rows[m][c]: min moved width placing the first m extents within [seg_start, c]
            f_rows = [[0 if c >= seg_start else inf for c in range(size)]]
            for i in range(count):
                a, w = starts[i], widths[i]
                prev = f_rows[-1]
                row = [inf] * size
                for c in range(size):
                    value = prev[c - w] + w if c >= w else inf
                    if a + w <= c and prev[a] < value:
                        value = prev[a]
                    row[c] = value
                f_rows.append(row)
            # r_rows[m][f]: min moved width placing extents[m:] within [f, seg_end]
            r_rows = [[0 if f <= seg_end else inf for f in range(size)]]
            for i in range(count - 1, -1, -1):
                a, w = starts[i], widths[i]
                nxt = r_rows[-1]
                row = [inf] * size
                for f in range(size):
                    value = nxt[f + w] + w if f + w <= seg_end else inf
                    if a >= f and a + w <= seg_end and nxt[a + w] < value:
                        value = nxt[a + w]
                    row[f] = value
                r_rows.append(row)
            r_rows.reverse()
            for gap in range(seg_start, seg_end - need + 1):
                for m in range(count + 1):
                    cost = f_rows[m][gap] + r_rows[m][gap + need]
                    if best is None or cost < best[0] or (cost == best[0] and gap < best[1]):
                        best = (cost, gap, m, seg_ext, f_rows, r_rows)
        if best is None or best[0] == inf:
            return None
        cost, gap, split, seg_ext, f_rows, r_rows = best
        starts = [s for s, _ in seg_ext]
        widths = [w for _, w in seg_ext]
        targets = {}
        ceiling = gap
        for i in range(split - 1, -1, -1):
            a, w = starts[i], widths[i]
            if a + w <= ceiling and f_rows[i][a] == f_rows[i + 1][ceiling]:
                ceiling = a
            else:
                ceiling -= w
                if ceiling != a:
                    targets[a] = ceiling
        floor = gap + need
        for i in range(split, len(seg_ext)):
            a, w = starts[i], widths[i]
            if a >= floor and r_rows[i + 1][a + w] == r_rows[i][floor]:
                floor = a + w
            else:
                if floor != a:
                    targets[a] = floor
                floor += w
        pending = [(src, targets[src], width) for src, width in zip(starts, widths) if src in targets]
        moves = []
        while pending:
            for index, (src, dst, width) in enumerate(pending):
                lo, hi = dst, dst + width
                if any(other_src < hi and lo < other_src + other_width
                       for other_src, _, other_width in pending if other_src != src):
                    continue
                moves.append((src, dst, width))
                del pending[index]
                break
            else:
                raise AssertionError('cyclic extent move plan')
        return cost, gap, moves

    def _move_extent(self, src, dst, span, fault):
        """Relocate one extent, staging through volume.reloc so a crash can finish it."""
        with self._transaction() as db:
            row = db.execute('SELECT length FROM mapping WHERE start = ? AND span = ?',
                             (src, span)).fetchone()
            if row is None:
                raise IOError('extent to move is not mapped')
            length = row[0]
        with self.image.open('rb') as file:
            file.seek(src * self._slot_size)
            data = file.read(length)
        if len(data) != length:
            raise IOError('extent to move is truncated')
        with self._reloc.open('wb') as file:
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        with self._transaction() as db:
            db.execute('INSERT OR REPLACE INTO reloc_state VALUES (1,?,?,?,?)',
                       (src, dst, span, length))
        with self.image.open('r+b') as file:
            file.seek(dst * self._slot_size)
            file.write(data)
            file.flush()
            os.fsync(file.fileno())
        if fault is not None:
            fault('after_move_sync', (src, dst, span))
        with self._transaction() as db:
            db.execute('UPDATE mapping SET start = ? WHERE start = ? AND span = ?', (dst, src, span))
            db.execute('DELETE FROM reloc_state WHERE id = 1')
        with suppress(OSError):
            self._reloc.unlink()

    def reservation(self, name):
        """The (start, slots) pair of a live reservation."""
        self._check_reservable()
        with self._locked():
            self._recover()
            with self._transaction() as db:
                row = db.execute('SELECT start, slots FROM reservations WHERE name = ?', (name,)).fetchone()
                if row is None:
                    raise KeyError(name)
                return row[0], row[1]

    def cancel_reservation(self, name):
        """Release a reservation; the name becomes reusable."""
        self._check_reservable()
        with self._locked():
            self._recover()
            with self._transaction() as db:
                if not db.execute('DELETE FROM reservations WHERE name = ?', (name,)).rowcount:
                    raise KeyError(name)

    def write_reserved(self, name, writes, *, fault=None):
        """Commit up to 8 blocks into a reservation's slots and consume it."""
        self._check_reservable()
        with self._locked():
            self._recover()
            with self._transaction() as db:
                row = db.execute('SELECT start, slots FROM reservations WHERE name = ?', (name,)).fetchone()
                if row is None:
                    raise KeyError(name)
                start, slots = row
                pairs = []
                try:
                    for item in writes:
                        block, body = item
                        pairs.append((block, body))
                except (TypeError, ValueError):
                    raise ValueError('writes must be (block, body) pairs') from None
                if not 1 <= len(pairs) <= 8:
                    raise ValueError('write_reserved takes 1 to 8 blocks')
                seen = set()
                encoded = []
                for block, body in pairs:
                    self._block(block)
                    if block in seen:
                        raise ValueError('duplicate logical block in batch')
                    seen.add(block)
                    if not isinstance(body, bytes) or len(body) != self._block_size:
                        raise ValueError('write requires one complete logical block')
                    compressed = zlib.compress(body)
                    packed = len(compressed) < len(body)
                    data = compressed if packed else body
                    span = (len(data) + self._slot_size - 1) // self._slot_size
                    encoded.append((block, data, span, int(packed), sha256(body).digest()))
                if sum(span for _, _, span, _, _ in encoded) > slots:
                    raise ValueError('batch exceeds the reserved capacity')
                offset = 0
                with self.image.open('r+b') as file:
                    for _, data, span, _, _ in encoded:
                        file.seek((start + offset) * self._slot_size)
                        file.write(data)
                        offset += span
                    file.flush()
                    os.fsync(file.fileno())
                if fault is not None:
                    fault('after_reserved_sync', (start, slots))
                offset = 0
                for block, data, span, packed, digest in encoded:
                    db.execute("REPLACE INTO mapping VALUES ('live',?,?,?,?,?,?)",
                               (block, start + offset, span, len(data), packed, digest))
                    offset += span
                db.execute('DELETE FROM reservations WHERE name = ?', (name,))

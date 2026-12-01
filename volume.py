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


class RetiredMedia(IOError):
    """A read or reservation fulfillment touches a permanently retired slot."""


_RESERVATION_NAME = re.compile(r'[A-Za-z0-9._-]{1,64}\Z')
MAX_RESERVATIONS = 32
MAX_RESERVATION_SLOTS = 512
MAX_RESERVATION_BLOCK = 2 ** 20
MAX_MEDIA_SLOTS = 512
MAX_MEDIA_BLOCK = 2 ** 20
MAX_RETIRE_BATCH = 512
MAX_REBUILD_EXTENTS = 8
MAX_REBUILD_RESERVATIONS = 4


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
                db.execute('CREATE TABLE IF NOT EXISTS retired_slots (slot INTEGER PRIMARY KEY)')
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

    @staticmethod
    def _retired(db):
        return frozenset(slot for (slot,) in db.execute('SELECT slot FROM retired_slots'))

    @staticmethod
    def _merge(intervals):
        merged = []
        for start, width in sorted(intervals):
            if merged and start <= merged[-1][0] + merged[-1][1]:
                prev_start, prev_width = merged[-1]
                merged[-1] = (prev_start, max(prev_width, start + width - prev_start))
            else:
                merged.append((start, width))
        return merged

    def _touches_retired(self, start, span, retired):
        return any(start + offset in retired for offset in range(span))

    def _free_runs(self, extents, reservations, retired=frozenset()):
        """Healthy runs: retired slots, extents and reservations are all barriers."""
        blocked = sorted(list(extents) + list(reservations)
                         + [(slot, 1) for slot in retired])
        cursor = 0
        for start, width in blocked:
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

    def _allocate(self, db, span, retired):
        for start, length in self._free_runs(self._extents(db), self._reservations(db), retired):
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
                retired = self._retired(db)
                start = self._allocate(db, span, retired)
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
                entry = db.execute('SELECT start,length,packed,digest,span FROM mapping WHERE root = ? AND logical = ?',
                                   (root, block)).fetchone()
                if entry is None:
                    return bytes(self._block_size)
                start, length, packed, digest, span = entry
                retired = self._retired(db)
                if self._touches_retired(start, span, retired):
                    raise RetiredMedia('extent includes a retired slot')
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

    def _check_media_support(self):
        if self._slots > MAX_MEDIA_SLOTS or self._block_size > MAX_MEDIA_BLOCK:
            raise ValueError('volume geometry exceeds media repair support')

    def retire_slots(self, slots):
        """Permanently retire physical slots; the record survives reopenings."""
        self._check_media_support()
        if not isinstance(slots, (list, tuple)) or not 1 <= len(slots) <= MAX_RETIRE_BATCH:
            raise ValueError('retire_slots takes a list or tuple of 1 to 512 slots')
        if any(type(slot) is not int or not 0 <= slot < self._slots for slot in slots):
            raise ValueError('slot number out of bounds')
        if len(set(slots)) != len(slots):
            raise ValueError('retire_slots requires distinct slot numbers')
        with self._locked():
            self._recover()
            with self._transaction() as db:
                db.executemany('INSERT OR IGNORE INTO retired_slots VALUES (?)',
                               ((slot,) for slot in slots))

    def retired_slots(self):
        """All retired slot numbers as an ascending tuple."""
        self._check_media_support()
        with self._locked():
            self._recover()
            with self._transaction() as db:
                return tuple(slot for (slot,) in
                             db.execute('SELECT slot FROM retired_slots ORDER BY slot'))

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
                retired = self._retired(db)
                plan = None
                for start, length in self._free_runs(extents, reservations, retired):
                    if length >= slots:
                        plan = (0, start, ())
                        break
                if plan is None:
                    plan = self._plan_defrag(extents, reservations, retired, slots)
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

    def _plan_defrag(self, extents, reservations, retired, need):
        """Cheapest (gap, moves) opening a run of need slots, or None.

        Extents keep their relative order and stay inside the segment bounded
        by the neighbouring reservations. Retired slots, and any extent that
        touches one, are uncrossable barriers: the damaged extent cannot move
        and healthy extents may never be relocated onto a retired slot. For a
        gap at g and a split after m extents, the left group must fit before g
        and the right group after g + need; each side's minimum moved width is
        a small knapsack-style DP over which extents stay put.
        """
        barriers = list(reservations)
        barriers.extend((slot, 1) for slot in retired)
        barriers.extend((start, width) for start, width in extents
                        if self._touches_retired(start, width, retired))
        blocked = self._merge(barriers)
        segments = []
        cursor = 0
        for start, width in blocked:
            if start > cursor:
                segments.append((cursor, start))
            cursor = max(cursor, start + width)
        if cursor < self._slots:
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
                retired = self._retired(db)
                if self._touches_retired(start, slots, retired):
                    raise RetiredMedia('reservation includes a retired slot')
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

    def _read_verified(self, start, length, packed, digest):
        """Read and fully decode an extent; return the body or None if untrusted."""
        try:
            with self.image.open('rb') as file:
                file.seek(start * self._slot_size)
                data = file.read(length)
            body = zlib.decompress(data) if packed else data
        except (OSError, zlib.error):
            return None
        if len(body) != self._block_size or sha256(body).digest() != digest:
            return None
        return body

    @staticmethod
    def _pack(tasks, free_runs):
        """Backtracking bin packing of contiguous tasks into the initial free runs."""
        # Reservations choose before same-sized fresh writes so the widest
        # reservation takes the lowest run that can hold it.
        ordered = sorted(tasks, key=lambda task: (-task[2],
                                                  0 if task[0] == 'res' else 1,
                                                  task[0], str(task[1])))
        bins = [[start, length, 0] for start, length in free_runs]
        placement = {}

        def fill(index):
            if index == len(ordered):
                return True
            _, key, size = ordered[index]
            for bin_ in bins:
                start, length, used = bin_
                if length - used >= size:
                    bin_[2] += size
                    placement[key] = start + used
                    if fill(index + 1):
                        return True
                    bin_[2] -= size
                    del placement[key]
            return False

        return placement if fill(0) else None

    def rebuild_media(self, extents, reservations, *, replacements=None,
                      new_slot_limit, fault=None):
        """Rebuild extents and reservations that touch retired slots.

        Every damaged physical extent is repaired for all roots and logical
        blocks referencing it, using either a verified in-image copy (shared,
        costing no slots) or a freshly written healthy extent fed by a
        verified in-image body or a digest-checked external replacement.
        Damaged reservations are relocated to healthy runs of the same width.
        All reference and reservation changes publish in one transaction.
        """
        self._check_media_support()
        if not isinstance(extents, (list, tuple)) or not isinstance(reservations, (list, tuple)):
            raise ValueError('extents and reservations must be lists or tuples')
        if len(extents) > MAX_REBUILD_EXTENTS or len(reservations) > MAX_REBUILD_RESERVATIONS:
            raise ValueError('rebuild_media takes at most 8 extents and 4 reservations')
        if not extents and not reservations:
            raise ValueError('rebuild_media requires at least one extent or reservation')
        if any(type(start) is not int for start in extents) or len(set(extents)) != len(extents):
            raise ValueError('extent starts must be distinct integers')
        if (any(not isinstance(name, str) for name in reservations)
                or len(set(reservations)) != len(reservations)):
            raise ValueError('reservation names must be distinct strings')
        if replacements is None:
            replacements = {}
        if not isinstance(replacements, dict):
            raise ValueError('replacements must be a dict keyed by extent start')
        if type(new_slot_limit) is not int or not 0 <= new_slot_limit <= self._slots:
            raise ValueError('invalid new slot limit')

        with self._locked():
            self._recover()
            # Phase 1: validate everything and resolve trusted sources, writing nothing.
            with self._transaction() as db:
                retired = self._retired(db)
                all_extents = self._extents(db)
                span_by_start = {start: span for start, span in all_extents}
                selected = set(extents)
                for key in replacements:
                    if key not in selected:
                        raise ValueError('replacement key is not a selected extent')
                plans = []
                for start in extents:
                    if start not in span_by_start:
                        raise ValueError('selected extent does not exist')
                    old_span = span_by_start[start]
                    if not self._touches_retired(start, old_span, retired):
                        raise ValueError('selected extent does not touch a retired slot')
                    rows = db.execute(
                        'SELECT root, logical, span, length, packed, digest FROM mapping '
                        'WHERE start = ? ORDER BY root, logical', (start,)).fetchall()
                    digests = {row[5] for row in rows}
                    if len(digests) != 1:
                        raise IOError('extent references disagree on their content digest')
                    digest = digests.pop()
                    replacement = replacements.get(start)
                    if replacement is not None:
                        if not isinstance(replacement, bytes) or len(replacement) != self._block_size:
                            raise ValueError('replacement body must be one complete logical block')
                        if sha256(replacement).digest() != digest:
                            raise ValueError('replacement body does not match the stored digest')
                    # In-image candidates: other physical extents, healthy first,
                    # accepted only after a real read and full decode verification.
                    share = None
                    candidates = db.execute(
                        'SELECT DISTINCT start, span, length, packed FROM mapping '
                        'WHERE digest = ? ORDER BY start', (digest,)).fetchall()
                    for cand_start, cand_span, cand_length, cand_packed in candidates:
                        if cand_start == start:
                            continue
                        if self._touches_retired(cand_start, cand_span, retired):
                            continue
                        body = self._read_verified(cand_start, cand_length, cand_packed, digest)
                        if body is not None:
                            share = (cand_start, cand_span, cand_length, cand_packed, body)
                            break
                    if replacement is None and share is None:
                        raise RetiredMedia(f'no trusted copy for extent starting at slot {start}')
                    trusted_body = replacement if replacement is not None else share[4]
                    compressed = zlib.compress(trusted_body)
                    packed = len(compressed) < len(trusted_body)
                    data = compressed if packed else trusted_body
                    write_span = (len(data) + self._slot_size - 1) // self._slot_size
                    plans.append({'start': start, 'old_span': old_span, 'share': share,
                                  'write': (data, write_span, len(data), int(packed))})
                reservation_rows = db.execute(
                    'SELECT name, start, slots FROM reservations ORDER BY name').fetchall()
                reservation_by_name = {name: (start, width)
                                       for name, start, width in reservation_rows}
                res_targets = []
                for name in reservations:
                    if name not in reservation_by_name:
                        raise ValueError('selected reservation does not exist')
                    start, width = reservation_by_name[name]
                    if not self._touches_retired(start, width, retired):
                        raise ValueError('selected reservation does not touch a retired slot')
                    res_targets.append((name, start, width))
                free_runs = list(self._free_runs(
                    all_extents, [(start, width) for _, start, width in reservation_rows], retired))

            result = self._plan_rebuild(plans, res_targets, free_runs,
                                        new_slot_limit)
            if result is None:
                raise NoSpace('no rebuild placement satisfies the slot sources and budget')
            decisions, placement = result

            # Phase 2: sync every freshly written extent into still-free healthy slots.
            plan_by_start = {plan['start']: plan for plan in plans}
            with self.image.open('r+b') as file:
                for start, kind in decisions:
                    if kind == 'write':
                        data = plan_by_start[start]['write'][0]
                        dst = placement[start]
                        file.seek(dst * self._slot_size)
                        file.write(data)
                file.flush()
                os.fsync(file.fileno())
            if fault is not None:
                # Nothing references the new bytes yet; a crash here is a clean retry.
                fault('after_rebuild_sync')

            # Phase 3: publish every repointed reference and relocated reservation atomically.
            with self._transaction() as db:
                for start, kind in decisions:
                    plan = plan_by_start[start]
                    if kind == 'share':
                        cand_start, cand_span, cand_length, cand_packed, _ = plan['share']
                        db.execute(
                            'UPDATE mapping SET start = ?, span = ?, length = ?, packed = ? '
                            'WHERE start = ? AND span = ?',
                            (cand_start, cand_span, cand_length, cand_packed,
                             start, plan['old_span']))
                    else:
                        _, write_span, write_length, write_packed = plan['write']
                        dst = placement[start]
                        db.execute(
                            'UPDATE mapping SET start = ?, span = ?, length = ?, packed = ? '
                            'WHERE start = ? AND span = ?',
                            (dst, write_span, write_length, write_packed,
                             start, plan['old_span']))
                for name, _, width in res_targets:
                    db.execute('UPDATE reservations SET start = ? WHERE name = ?',
                               (placement[name], name))

    def _plan_rebuild(self, plans, res_targets, free_runs, new_slot_limit):
        """Choose share-vs-write per extent and pack writes plus reservations."""
        res_tasks = [('res', name, width) for name, _, width in res_targets]
        decisions = []

        def choose(index, write_tasks, cost):
            if cost > new_slot_limit:
                return None
            if index == len(plans):
                placement = self._pack(write_tasks + res_tasks, free_runs)
                if placement is None:
                    return None
                return list(decisions), placement
            plan = plans[index]
            start = plan['start']
            if plan['share'] is not None:
                decisions.append((start, 'share'))
                found = choose(index + 1, write_tasks, cost)
                if found is not None:
                    return found
                decisions.pop()
            _, write_span, _, _ = plan['write']
            decisions.append((start, 'write'))
            found = choose(index + 1,
                           write_tasks + [('ext', start, write_span)],
                           cost + write_span)
            if found is not None:
                return found
            decisions.pop()
            return None

        return choose(0, [], 0)

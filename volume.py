"""Copy-on-write block mapping over a size-capped raw image."""

import fcntl
import json
import os
import re
import sqlite3
import struct
import zlib
from contextlib import closing, contextmanager, suppress
from hashlib import sha256
from pathlib import Path


class NoSpace(RuntimeError):
    pass


class RetiredMedia(IOError):
    """A read or reservation fulfillment touches a permanently retired slot."""


class ForkConflict(ValueError):
    """A publish cannot merge a fork's trial changes with the current live."""

    def __init__(self, blocks):
        self.blocks = tuple(sorted(set(blocks)))
        super().__init__(f'fork publish conflicts on logical blocks {list(self.blocks)}')


class DeltaFormatError(ValueError):
    """A delta stream is malformed, truncated or fails its digest checks."""


class DeltaBaseMismatch(ValueError):
    """A well-formed delta was built against a different live view."""

    def __init__(self, current):
        self.current = current
        super().__init__(f'delta base does not match the current live identity {current}')


class DeltaBusy(RuntimeError):
    """Another export or import already owns the transfer role in this volume."""


_RESERVATION_NAME = re.compile(r'[A-Za-z0-9._-]{1,64}\Z')
_ROOT_NAME = re.compile(r'[A-Za-z0-9._-]{1,64}\Z')
MAX_RESERVATIONS = 32
MAX_RESERVATION_SLOTS = 512
MAX_RESERVATION_BLOCK = 2 ** 20
MAX_MEDIA_SLOTS = 512
MAX_MEDIA_BLOCK = 2 ** 20
MAX_RETIRE_BATCH = 512
MAX_REBUILD_EXTENTS = 8
MAX_REBUILD_RESERVATIONS = 4
MAX_FORK_SLOTS = 512
MAX_FORK_BLOCK_SIZE = 2 ** 20
MAX_FORK_BLOCKS = 4096
MAX_FORKS = 8
MAX_FORK_WRITES = 8
MAX_FORK_WATCHES = 8
MAX_DELTA_BLOCKS = 4096
MAX_DELTA_SLOTS = 512
MAX_DELTA_BLOCK_SIZE = 2 ** 20
MAX_DELTA_RECORDS = 32
MAX_DELTA_STAGING = 32 * 2 ** 20 + 4096
MAX_RETENTION_SNAPSHOTS = 8
MAX_RETENTION_REQUIRED_BLOCKS = 8
MAX_RETENTION_WRITES = 4
MAX_RETENTION_BLOCKS = 4096
MAX_RETENTION_SLOTS = 512
MAX_RETENTION_BLOCK_SIZE = 2 ** 20
_RETENTION_STATE = 'retention_state'
MAX_PROTECTED_SNAPSHOTS = 4
MAX_PROTECT_BLOCKS_PER_CALL = 8
MAX_PROTECT_BLOCKS = 4096
MAX_PROTECT_SLOTS = 512
MAX_PROTECT_BLOCK_SIZE = 2 ** 20
_DELTA_MAGIC = b'COWDLT1\x00'
_DELTA_HEADER = struct.Struct('>8sIII32s32s')
_DELTA_RECORD = struct.Struct('>IB')
_DELTA_KIND_ZERO = 0
_DELTA_KIND_BODY = 1
_BASE_PREFIX = '#base#'
_TRIAL_PREFIX = '#fork#'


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
        self._publish_staging = root / 'volume.publish'
        self._delta_stage = root / 'volume.delta'
        self._retention_stage = root / 'volume.retention'
        self._transfer_file = root / 'volume.transfer'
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
                db.execute('CREATE TABLE IF NOT EXISTS roots '
                           "(name TEXT PRIMARY KEY, kind TEXT NOT NULL DEFAULT 'snapshot')")
                db.execute("INSERT OR IGNORE INTO roots(name, kind) VALUES ('live', 'live')")
                # Older metadata only knew snapshots and live; add the kind tag
                # in place so existing volumes open without rebuilding anything.
                columns = {row[1] for row in db.execute('PRAGMA table_info(roots)')}
                if 'kind' not in columns:
                    db.execute("ALTER TABLE roots RENAME TO roots_old")
                    db.execute('CREATE TABLE roots (name TEXT PRIMARY KEY, kind TEXT NOT NULL DEFAULT \'snapshot\')')
                    db.execute("INSERT INTO roots(name, kind) SELECT name, "
                               "CASE WHEN name = 'live' THEN 'live' ELSE 'snapshot' END FROM roots_old")
                    db.execute('DROP TABLE roots_old')
                db.execute('''CREATE TABLE IF NOT EXISTS mapping (
                    root TEXT REFERENCES roots(name) ON DELETE CASCADE, logical INTEGER, start INTEGER,
                    span INTEGER, length INTEGER, packed INTEGER, digest BLOB, PRIMARY KEY (root, logical))''')
                db.execute('CREATE TABLE IF NOT EXISTS reservations (name TEXT PRIMARY KEY, start INTEGER, slots INTEGER)')
                db.execute('CREATE TABLE IF NOT EXISTS retired_slots (slot INTEGER PRIMARY KEY)')
                db.execute('''CREATE TABLE IF NOT EXISTS reloc_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1), src INTEGER, dst INTEGER, span INTEGER, length INTEGER)''')
                db.execute('''CREATE TABLE IF NOT EXISTS fork_watches (
                    fork_name TEXT REFERENCES roots(name) ON DELETE CASCADE,
                    logical INTEGER, digest BLOB, PRIMARY KEY (fork_name, logical))''')
                db.execute('''CREATE TABLE IF NOT EXISTS publish_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1), fork_name TEXT, phase TEXT, plan TEXT)''')
                db.execute('''CREATE TABLE IF NOT EXISTS delta_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1), plan TEXT)''')
                db.execute('''CREATE TABLE IF NOT EXISTS delta_extensions (
                    start INTEGER, span INTEGER)''')
                db.execute('''CREATE TABLE IF NOT EXISTS snapshot_protections (
                    name TEXT PRIMARY KEY REFERENCES roots(name) ON DELETE CASCADE)''')
                db.execute('''CREATE TABLE IF NOT EXISTS protection_blocks (
                    name TEXT NOT NULL REFERENCES snapshot_protections(name) ON DELETE CASCADE,
                    logical INTEGER NOT NULL,
                    digest BLOB NOT NULL,
                    PRIMARY KEY (name, logical))''')
                db.execute('''CREATE TABLE IF NOT EXISTS protection_materials (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL REFERENCES snapshot_protections(name) ON DELETE CASCADE,
                    logical INTEGER NOT NULL,
                    start INTEGER NOT NULL,
                    span INTEGER NOT NULL,
                    length INTEGER NOT NULL,
                    packed INTEGER NOT NULL,
                    digest BLOB NOT NULL,
                    fresh INTEGER NOT NULL DEFAULT 0)''')
                db.execute('CREATE INDEX IF NOT EXISTS idx_protection_materials_block '
                           'ON protection_materials(name, logical)')
                db.execute('''CREATE TABLE IF NOT EXISTS retention_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1), phase TEXT NOT NULL, plan TEXT NOT NULL)''')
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
        self._recover_publish()
        self._recover_delta()
        self._recover_retention()

    def _recover_delta(self):
        """Release the occupancy an interrupted import reserved.

        Staged bytes live only in slots still free when the import was planned
        and in the extension table. The old live view was never remapped, so
        forgetting the extensions restores the pre-import layout. A running
        transfer is left entirely alone: its extension rows and staging bytes
        belong to a live operation, not to residue.
        """
        handle = self._claim_transfer()
        running = handle is None
        try:
            with self._transaction() as db:
                row = db.execute('SELECT 1 FROM delta_state WHERE id = 1').fetchone()
                if row is None:
                    return
                if running:
                    return
                db.execute('DELETE FROM delta_state WHERE id = 1')
                db.execute('DELETE FROM delta_extensions')
            with suppress(OSError):
                self._delta_stage.unlink()
        finally:
            if handle is not None:
                self._release_transfer(handle)

    def _recover_publish(self):
        """Resolve an interrupted fork publish.

        A 'staged' publish never decided anything: its prepared bytes live only
        in still-free slots (plus the at-most-one-block staging file), so the
        old view is restored simply by dropping the state. A 'committing'
        publish has durably decided: the same image writes and the same mapping
        transaction are redone so every instance converges on the new view.
        """
        with self._transaction() as db:
            row = db.execute('SELECT fork_name, phase, plan FROM publish_state WHERE id = 1').fetchone()
            if row is None:
                if self._publish_staging.exists():
                    with suppress(OSError):
                        self._publish_staging.unlink()
                return
            fork_name, phase, plan_text = row
            plan = json.loads(plan_text)
            if phase == 'staged':
                db.execute('DELETE FROM publish_state WHERE id = 1')
            elif phase == 'committing':
                self._apply_publish_plan(db, plan)
                db.execute('DELETE FROM publish_state WHERE id = 1')
            else:
                raise IOError(f'unknown publish recovery phase {phase!r}')
        with suppress(OSError):
            self._publish_staging.unlink()

    def _recover_retention(self):
        """Resolve an interrupted retention batch.

        A 'prepared' batch has durably journaled the original bytes of every
        image range its new extents overwrote in slots still held by the
        selected snapshots, then synced the new bytes. The decision never
        became durable, so the journal is replayed to restore those ranges and
        the old visible state returns; new bytes left in initially free slots
        are harmless orphan data. A 'committed' batch already deleted the
        selected snapshots and swapped live in one transaction, so the new
        state is the complete one and only the residue is removed.
        """
        with self._transaction() as db:
            row = db.execute('SELECT phase, plan FROM retention_state WHERE id = 1').fetchone()
            if row is None:
                with suppress(OSError):
                    self._retention_stage.unlink()
                return
            phase, plan_text = row
            plan = json.loads(plan_text)
            if phase == 'prepared':
                try:
                    backup = self._retention_stage.read_bytes()
                except FileNotFoundError as error:
                    raise IOError('interrupted retention is missing its staging file') from error
                with self.image.open('r+b') as file:
                    for item in plan.get('backup', ()):
                        target_offset = item['target_offset']
                        length = item['length']
                        backup_offset = item['backup_offset']
                        if len(backup) < backup_offset + length:
                            raise IOError('retention staging file is truncated')
                        file.seek(target_offset)
                        file.write(backup[backup_offset:backup_offset + length])
                    file.flush()
                    os.fsync(file.fileno())
                db.execute('DELETE FROM retention_state WHERE id = 1')
            elif phase == 'committed':
                db.execute('DELETE FROM retention_state WHERE id = 1')
            else:
                raise IOError(f'unknown retention recovery phase {phase!r}')
        with suppress(OSError):
            self._retention_stage.unlink()

    def _check_fork_support(self):
        if (self._slots > MAX_FORK_SLOTS or self._block_size > MAX_FORK_BLOCK_SIZE
                or self._blocks > MAX_FORK_BLOCKS):
            raise ValueError('volume geometry exceeds writable-fork support')

    @staticmethod
    def _valid_root_name(name):
        return isinstance(name, str) and bool(_ROOT_NAME.fullmatch(name)) and name != 'live'

    @staticmethod
    def _base_root(name):
        return _BASE_PREFIX + name

    @staticmethod
    def _trial_root(name):
        return _TRIAL_PREFIX + name

    def _require_user_root(self, db, name):
        """Resolve a caller-named root; hidden roots and missing names are errors."""
        if not isinstance(name, str) or name.startswith(_BASE_PREFIX) or name.startswith(_TRIAL_PREFIX):
            raise KeyError(name)
        row = db.execute('SELECT kind FROM roots WHERE name = ?', (name,)).fetchone()
        if row is None:
            raise KeyError(name)
        return row[0]

    def _require_fork(self, db, name):
        kind = self._require_user_root(db, name)
        if kind != 'fork':
            raise ValueError(f'{name!r} is not a writable fork')
        return kind

    def _mapping_row(self, db, root, block):
        return db.execute(
            'SELECT start, span, length, packed, digest FROM mapping WHERE root = ? AND logical = ?',
            (root, block)).fetchone()

    def _read_row_verified(self, row):
        """Read an extent described by a mapping row with full verification."""
        start, span, length, packed, digest = row
        body = self._read_verified(start, length, packed, digest)
        if body is None:
            raise IOError('corrupt backing extent')
        return body

    def _block(self, block):
        if type(block) is not int or not 0 <= block < self._blocks:
            raise ValueError('logical block out of bounds')

    @staticmethod
    def _extents(db):
        rows = db.execute('SELECT DISTINCT start, span FROM mapping ORDER BY start').fetchall()
        rows += db.execute('SELECT start, span FROM delta_extensions').fetchall()
        # Protection materials are physical occupancy too; intervals shared
        # with mapping extents are deduplicated by the final set.
        rows += db.execute('SELECT DISTINCT start, span FROM protection_materials').fetchall()
        return tuple(sorted(set(rows)))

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
            self._recover_transfer()
            with self._transaction() as db:
                return self._extents(db)

    @contextmanager
    def _transfer(self):
        """Claim the volume's single export/import role without blocking I/O."""
        handle = self._claim_transfer()
        if handle is None:
            raise DeltaBusy('another delta export or import owns this volume')
        try:
            yield
        finally:
            self._release_transfer(handle)

    def _claim_transfer(self):
        """Take the transfer role; None means another live transfer holds it."""
        try:
            handle = self._transfer_file.open('a')
        except FileNotFoundError:
            return None
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            return None
        return handle

    @staticmethod
    def _release_transfer(handle):
        with suppress(OSError):
            fcntl.flock(handle, fcntl.LOCK_UN)
        handle.close()

    def _sweep_transfer(self):
        """Residue-only cleanup used by a normal access after a transfer died."""
        with self._transaction() as db:
            db.execute('DELETE FROM delta_state')
            db.execute('DELETE FROM delta_extensions')
        with suppress(OSError):
            self._delta_stage.unlink()

    def _recover_transfer(self):
        """Clear residue from a transfer that died, unless one is still running."""
        handle = self._claim_transfer()
        if handle is None:
            return
        try:
            self._sweep_transfer()
        finally:
            self._release_transfer(handle)

    def _delta_fault(self, fault, *event):
        """Call the caller's fault hook outside the volume lock.

        Export passes ('after_delta_record', block); import passes just
        ('before_delta_activate',) as one argument.
        """
        if fault is not None:
            fault(*event)

    def _delta_write(self, sink, data):
        """Blocking write honoring positive short writes; no progress fails."""
        total = 0
        while total < len(data):
            received = sink.write(data[total:])
            if type(received) is not int or received <= 0 or received > len(data) - total:
                raise IOError('delta sink made no progress')
            total += received

    def export_delta(self, base, target, sink, *, fault=None):
        """Stream the logical block differences from snapshot base to snapshot target.

        Both snapshots' logical versions are fixed before the first byte leaves
        the volume, so deleting or recreating either name mid-stream cannot
        change what is sent. Equality is whole-block content (a hole equals an
        explicit zero block). Changed non-zero target bodies are read, verified
        and saved to the volume's staging file while the volume lock is held;
        the stream is replayed afterwards without holding the lock across
        ``sink.write``.
        """
        self._check_delta_support()
        with self._transfer():
            with self._locked():
                self._recover()
                self._recover_transfer()
                with self._transaction() as db:
                    base_root = self._delta_root(db, base)
                    target_root = self._delta_root(db, target)
                    base_map = self._delta_mapping(db, base_root)
                    target_map = self._delta_mapping(db, target_root)
                    retired = self._retired(db)
                    zero_digest = sha256(bytes(self._block_size)).digest()
                    # Stored digests already name each block's logical content
                    # (holes hash the zero block), so equality needs no read.
                    base_digests = [zero_digest if block not in base_map else base_map[block][4]
                                    for block in range(self._blocks)]
                    target_digests = [zero_digest if block not in target_map else target_map[block][4]
                                      for block in range(self._blocks)]
                    base_id = self._delta_identity_from(
                        base_digests, self._blocks, self._block_size)
                    target_id = self._delta_identity_from(
                        target_digests, self._blocks, self._block_size)
                    changed = [block for block in range(self._blocks)
                               if base_digests[block] != target_digests[block]]
                    if len(changed) > MAX_DELTA_RECORDS:
                        raise ValueError('delta would carry more than 32 change records')
                    staged = {}
                    offset = 0
                    try:
                        with self._delta_stage.open('wb') as stage:
                            for block in changed:
                                if target_digests[block] == zero_digest:
                                    staged[block] = None
                                    continue
                                row = target_map[block]
                                body, trusted = self._delta_block(
                                    row[0], row[2], row[3], row[4], retired)
                                if not trusted:
                                    if self._touches_retired(row[0], row[2], retired):
                                        raise RetiredMedia('extent includes a retired slot')
                                    raise IOError('corrupt backing extent')
                                if sha256(body).digest() != target_digests[block]:
                                    raise IOError('corrupt backing extent')
                                staged[block] = (offset, target_digests[block])
                                stage.write(body)
                                offset += len(body)
                                del body
                            stage.flush()
                            os.fsync(stage.fileno())
                    except BaseException:
                        with suppress(OSError):
                            self._delta_stage.unlink()
                        raise
            del base_digests, target_digests
            digest = sha256()

            def emit(data):
                digest.update(data)
                self._delta_write(sink, data)

            try:
                emit(_DELTA_HEADER.pack(_DELTA_MAGIC, self._blocks, self._block_size,
                                        len(changed), base_id, target_id))
                if changed:
                    with self._delta_stage.open('rb') as stage:
                        for block in changed:
                            item = staged[block]
                            if item is None:
                                emit(struct.pack('>IB', block, _DELTA_KIND_ZERO))
                            else:
                                emit(struct.pack('>IB', block, _DELTA_KIND_BODY))
                                offset, stored = item
                                stage.seek(offset)
                                body = stage.read(self._block_size)
                                if (len(body) != self._block_size
                                        or sha256(body).digest() != stored):
                                    raise IOError('delta staging bytes are unreadable')
                                emit(body)
                                del body
                            self._delta_fault(fault, 'after_delta_record', block)
                self._delta_write(sink, digest.digest())
            finally:
                with suppress(OSError):
                    self._delta_stage.unlink()
                body = None
        return target_id.hex()

    def _delta_read_exact(self, source, size):
        """Collect exactly size bytes; short reads are honored, EOF is an error.

        A single preallocated buffer keeps the transient footprint bounded even
        when the source dribbles out one byte per read, and the whole body is
        only copied once.
        """
        buffer = bytearray(size)
        position = 0
        while position < size:
            data = source.read(size - position)
            if not isinstance(data, bytes):
                raise IOError('delta source returned a non-bytes read')
            if not data:
                raise DeltaFormatError('delta stream ends before its trailer')
            if len(data) > size - position:
                raise DeltaFormatError('delta source over-read its record')
            buffer[position:position + len(data)] = data
            position += len(data)
        return bytes(buffer)

    def _delta_receive(self, source):
        """Collect and checksum a whole stream, staging bodies; no volume lock."""
        header = self._delta_read_exact(source, _DELTA_HEADER.size)
        magic, blocks, block_size, count, base_id, target_id = _DELTA_HEADER.unpack(header)
        if magic != _DELTA_MAGIC:
            raise DeltaFormatError('delta magic is not COWDLT1')
        if (blocks != self._blocks or block_size != self._block_size
                or not self._delta_geometry_ok(blocks, block_size)):
            raise DeltaFormatError('delta geometry does not match this volume')
        if count > MAX_DELTA_RECORDS:
            raise DeltaFormatError('delta carries too many change records')
        if count * (block_size + _DELTA_RECORD.size) > MAX_DELTA_STAGING:
            raise DeltaFormatError('delta records exceed the staging budget')
        zero = bytes(block_size)
        zero_digest = sha256(zero).digest()
        digest = sha256(header)
        records, previous, offsets = [], -1, {}
        offset = 0
        stage = self._delta_stage.open('wb')
        try:
            with stage:
                for _ in range(count):
                    raw = self._delta_read_exact(source, _DELTA_RECORD.size)
                    digest.update(raw)
                    block, kind = _DELTA_RECORD.unpack(raw)
                    if block <= previous:
                        raise DeltaFormatError('delta block numbers are not strictly ascending')
                    if block >= self._blocks:
                        raise DeltaFormatError('delta block number is out of bounds')
                    previous = block
                    if kind == _DELTA_KIND_ZERO:
                        records.append((block, 0, zero_digest))
                        continue
                    if kind != _DELTA_KIND_BODY:
                        raise DeltaFormatError('delta record kind is unknown')
                    body = self._delta_read_exact(source, block_size)
                    if body == zero:
                        raise DeltaFormatError('delta body record is all zeros')
                    digest.update(body)
                    body_digest = sha256(body).digest()
                    stage.write(body)
                    records.append((block, 1, body_digest))
                    offsets[body_digest] = offset
                    offset += block_size
                    del body
                trailer = self._delta_read_exact(source, sha256().digest_size)
                if trailer != digest.digest():
                    raise DeltaFormatError('delta trailer checksum does not match its bytes')
                extra = source.read(1)
                if not isinstance(extra, bytes):
                    raise IOError('delta source returned a non-bytes read')
                if extra:
                    raise DeltaFormatError('delta stream has bytes after its trailer')
                stage.flush()
                os.fsync(stage.fileno())
        except BaseException:
            with suppress(OSError):
                self._delta_stage.unlink()
            raise
        return {
            'blocks': blocks, 'block_size': block_size, 'count': count,
            'base': base_id, 'target': target_id, 'records': records,
            'zero_digest': zero_digest, 'offsets': offsets}

    def apply_delta(self, source, *, fault=None):
        """Receive and conditionally activate a delta against the current live.

        The stream is collected and checksummed before any volume lock is held.
        One locked operation then re-checks the base against the live of that
        moment (so local writes made during reception count), actually reads
        every retained local block, decides capacity, syncs all new extents and
        swaps the live mapping in a single transaction.
        """
        self._check_delta_support()
        with self._transfer():
            with self._locked():
                self._recover()
                self._recover_transfer()
            try:
                received = self._delta_receive(source)
            except BaseException:
                with suppress(OSError):
                    self._delta_stage.unlink()
                raise
            try:
                with self._locked():
                    self._delta_activate(received, fault)
            except BaseException:
                # Any failure before the swap leaves the old live view intact;
                # clear the planned occupancy and staged bytes so a retry and
                # the next normal access both start clean.
                self._discard_delta_residue()
                raise
            with suppress(OSError):
                self._delta_stage.unlink()
        return received['target'].hex()

    def _discard_delta_residue(self):
        with self._locked():
            with self._transaction() as db:
                db.execute('DELETE FROM delta_state')
                db.execute('DELETE FROM delta_extensions')
        with suppress(OSError):
            self._delta_stage.unlink()

    def _delta_activate(self, received, fault):
        """Validate, allocate, sync and swap; all under the volume lock."""
        blocks, block_size = received['blocks'], received['block_size']
        base_id, target_id = received['base'], received['target']
        records, zero_digest = received['records'], received['zero_digest']
        offsets = received['offsets']
        kinds = {block: kind for block, kind, _digest in records}
        with self._transaction() as db:
            live_map = self._delta_mapping(db, 'live')
            retired = self._retired(db)
        # The baseline identity covers every current live block. Blocks the
        # delta replaces may use their stored digest without a read; every
        # retained block must additionally be readable for real, not merely
        # carry a stored digest, and then contributes what was actually read.
        digests = []
        for block in range(blocks):
            row = live_map.get(block)
            if row is None:
                digests.append(zero_digest)
            elif block in kinds:
                digests.append(row[4])
            else:
                start, span, length, packed, stored = row
                if self._touches_retired(start, length, retired):
                    raise RetiredMedia('extent includes a retired slot')
                body = self._read_verified(start, length, packed, stored)
                if body is None:
                    raise DeltaFormatError('delta inherits an unreadable live block')
                digests.append(sha256(body).digest())
                del body
        current_id = self._delta_identity_from(digests, blocks, block_size)
        if current_id != base_id:
            raise DeltaBaseMismatch(current_id.hex())
        # Refuse any record that leaves the logical content alone, then check
        # the received records really describe the promised target.
        for block, kind, digest in records:
            if digests[block] == digest:
                raise DeltaFormatError('delta carries a record that changes nothing')
            digests[block] = digest
        if self._delta_identity_from(digests, blocks, block_size) != target_id:
            raise DeltaFormatError('delta target identity does not match its records')
        # Encode each new body like write() (compress when it helps) and plan
        # every extent before touching an image byte, reading staging one block
        # at a time so at most one body (plus its compressed form) is in memory.
        encoded = []
        with self._delta_stage.open('rb') as stage:
            for block, kind, digest in records:
                if kind == 0:
                    encoded.append([block, 'zero'])
                    continue
                stage.seek(offsets[digest])
                body = stage.read(block_size)
                if len(body) != block_size or sha256(body).digest() != digest:
                    raise IOError('delta staging bytes are unreadable')
                compressed = zlib.compress(body)
                packed = len(compressed) < block_size
                length = len(compressed) if packed else block_size
                span = (length + self._slot_size - 1) // self._slot_size
                encoded.append([block, 'body', span, digest, packed, length, offsets[digest]])
                del body, compressed
        with self._transaction() as db:
            free_runs = list(self._free_runs(
                self._extents(db), self._reservations(db), retired))
        placement = self._pack(
            [('delta', entry[0], entry[2]) for entry in encoded if entry[1] == 'body'],
            free_runs)
        if placement is None:
            raise NoSpace('no free run arrangement can hold the delta extents')
        for entry in encoded:
            if entry[1] == 'body':
                entry.append(placement[entry[0]])
        if any(entry[1] == 'body' for entry in encoded):
            # Record the planned occupancy before any image byte moves, so a
            # process that dies mid-sync leaves the extension view for recovery.
            with self._transaction() as db:
                db.execute('DELETE FROM delta_extensions')
                db.executemany('INSERT INTO delta_extensions VALUES (?,?)',
                               ((entry[7], entry[2]) for entry in encoded
                                if entry[1] == 'body'))
                db.execute('INSERT OR REPLACE INTO delta_state VALUES (1, ?)',
                           (json.dumps({'base': base_id.hex(),
                                        'target': target_id.hex()}),))
            # Sync every new extent before anything references it; then, and
            # only once the bytes are durable, the single mapping swap may
            # happen below in one transaction.
            self._delta_sync(encoded)
            self._delta_fault(fault, 'before_delta_activate')
        self._delta_publish(encoded)

    def _delta_sync(self, encoded):
        with self._delta_stage.open('rb') as stage, self.image.open('r+b') as file:
            for entry in encoded:
                if entry[1] != 'body':
                    continue
                _block, _kind, _span, _digest, packed, length, offset, start = entry
                stage.seek(offset)
                body = stage.read(self._block_size)
                if packed:
                    data = zlib.compress(body)
                    if len(data) != length:
                        raise IOError('delta staging bytes changed while syncing')
                else:
                    data = body
                file.seek(start * self._slot_size)
                file.write(data)
                del body, data
            file.flush()
            os.fsync(file.fileno())

    def _delta_publish(self, encoded):
        with self._transaction() as db:
            for entry in encoded:
                block, kind = entry[0], entry[1]
                if kind == 'zero':
                    db.execute("DELETE FROM mapping WHERE root = 'live' AND logical = ?",
                               (block,))
                    continue
                _block, _kind, span, digest, packed, length, _offset, start = entry
                db.execute("REPLACE INTO mapping VALUES ('live',?,?,?,?,?,?)",
                           (block, start, span, length, int(packed), digest))
            db.execute('DELETE FROM delta_state')
            db.execute('DELETE FROM delta_extensions')

    def _allocate(self, db, span, retired):
        for start, length in self._free_runs(self._extents(db), self._reservations(db), retired):
            if length >= span:
                return start
        raise NoSpace(f'no contiguous run of {span} slots')

    def _check_delta_support(self):
        if (self._blocks > MAX_DELTA_BLOCKS or self._slots > MAX_DELTA_SLOTS
                or self._block_size > MAX_DELTA_BLOCK_SIZE):
            raise ValueError('volume geometry exceeds delta transfer support')

    @staticmethod
    def _delta_geometry_ok(blocks, block_size):
        return (type(blocks) is int and 0 < blocks <= MAX_DELTA_BLOCKS
                and type(block_size) is int and 0 < block_size <= MAX_DELTA_BLOCK_SIZE)

    def _delta_root(self, db, name):
        """Resolve a read-only snapshot participating in an export."""
        if (not isinstance(name, str) or not _ROOT_NAME.fullmatch(name)
                or name == 'live' or name.startswith(_BASE_PREFIX)
                or name.startswith(_TRIAL_PREFIX)):
            raise ValueError('invalid snapshot name')
        kind = self._require_user_root(db, name)
        if kind != 'snapshot':
            raise ValueError('delta export requires read-only snapshot names')
        return name

    def _delta_mapping(self, db, root):
        return {block: (start, span, length, packed, digest)
                for block, start, span, length, packed, digest in db.execute(
                    'SELECT logical, start, span, length, packed, digest FROM mapping '
                    'WHERE root = ? ORDER BY logical', (root,))}

    def _delta_block(self, start, length, packed, digest, retired):
        """Decode and verify one mapped block; returns (body or None, trusted)."""
        if self._touches_retired(start, length, retired):
            return None, False
        body = self._read_verified(start, length, packed, digest)
        return body, body is not None

    @staticmethod
    def _zero_digest(block_size, cache):
        digest = cache.get(block_size)
        if digest is None:
            digest = cache[block_size] = sha256(bytes(block_size)).digest()
        return digest

    def _delta_identity_from(self, digests, blocks, block_size):
        return sha256(struct.pack('>II', blocks, block_size) + b''.join(digests)).digest()

    def write(self, block, body, *, root='live'):
        self._block(block)
        if not isinstance(body, bytes) or len(body) != self._block_size:
            raise ValueError('write requires one complete logical block')
        compressed = zlib.compress(body)
        packed = len(compressed) < len(body)
        data = compressed if packed else body
        span = (len(data) + self._slot_size - 1) // self._slot_size
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                if root != 'live':
                    self._check_fork_support()
                    self._require_fork(db, root)
                    if self._mapping_row(db, self._trial_root(root), block) is None:
                        if db.execute('SELECT COUNT(*) FROM mapping WHERE root = ?',
                                      (self._trial_root(root),)).fetchone()[0] >= MAX_FORK_WRITES:
                            raise ValueError('fork already holds the maximum number of trial blocks')
                retired = self._retired(db)
                start = self._allocate(db, span, retired)
                with self.image.open('r+b') as file:
                    file.seek(start * self._slot_size)
                    file.write(data)
                    file.flush()
                    os.fsync(file.fileno())
                if root == 'live':
                    db.execute("REPLACE INTO mapping VALUES ('live',?,?,?,?,?,?)",
                               (block, start, span, len(data), int(packed), sha256(body).digest()))
                else:
                    db.execute('REPLACE INTO mapping VALUES (?,?,?,?,?,?,?)',
                               (self._trial_root(root), block, start, span, len(data),
                                int(packed), sha256(body).digest()))

    def read(self, block, *, root='live'):
        self._block(block)
        if root != 'live':
            self._check_fork_support()
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                kind = self._require_user_root(db, root)
                protected = (kind == 'snapshot'
                             and db.execute('SELECT 1 FROM snapshot_protections WHERE name = ?',
                                            (root,)).fetchone() is not None)
                try:
                    return self._read_root_body(db, root, kind, block)
                except IOError as original:
                    # A protected snapshot falls back to the materials its
                    # protection holds; anything untrusted keeps the original
                    # read error. Non-protected roots keep the old path.
                    if not protected:
                        raise
                    recovered = self._read_protected_material(db, root, block)
                    if recovered is None:
                        raise
                    return recovered

    def _read_root_body(self, db, root, kind, block):
        """The pre-protection read path: fork trial/base lookup or one root."""
        lookup_roots = (
            (self._trial_root(root), self._base_root(root))
            if kind == 'fork' else (root,))
        entry = None
        for lookup in lookup_roots:
            entry = self._mapping_row(db, lookup, block)
            if entry is not None:
                break
        if entry is None:
            return bytes(self._block_size)
        start, span, length, packed, digest = entry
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

    def _read_protected_material(self, db, name, block):
        """Recover one protected block from held materials, fully verified.

        Returns the logical body or None when no held material is healthy and
        checksum-valid against the snapshot block's original digest. Read-only:
        it never touches the image, mapping or retirement records.
        """
        registered = db.execute(
            'SELECT digest FROM protection_blocks WHERE name = ? AND logical = ?',
            (name, block)).fetchone()
        if registered is None:
            return None
        expected = registered[0]
        current = self._mapping_row(db, name, block)
        if current is not None:
            # The snapshot mapping is immutable while the protection exists;
            # its stored digest is the authoritative original content hash.
            expected = current[4]
        retired = self._retired(db)
        materials = db.execute(
            'SELECT start, span, length, packed, digest FROM protection_materials '
            'WHERE name = ? AND logical = ? ORDER BY id', (name, block)).fetchall()
        for start, span, length, packed, _material_digest in materials:
            if self._touches_retired(start, span, retired):
                continue
            body = self._read_verified(start, length, packed, expected)
            if body is not None:
                return body
        return None

    def snapshot(self, name):
        if not self._valid_root_name(name):
            raise ValueError('invalid snapshot name')
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                if db.execute('SELECT 1 FROM roots WHERE name = ?', (name,)).fetchone() is not None:
                    raise ValueError('root name is already in use')
                db.execute("INSERT INTO roots(name, kind) VALUES (?, 'snapshot')", (name,))
                db.execute("INSERT INTO mapping SELECT ?,logical,start,span,length,packed,digest FROM mapping WHERE root = 'live'", (name,))

    def drop(self, name):
        if name == 'live' or not self._valid_root_name(name):
            raise ValueError('invalid snapshot name')
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                row = db.execute('SELECT kind FROM roots WHERE name = ?', (name,)).fetchone()
                if row is None:
                    raise KeyError(name)
                if row[0] != 'snapshot':
                    raise ValueError(f'{name!r} is a writable fork; use discard_fork')
                # Removing the protection releases its registration; material
                # segments still referenced by mappings or other protections
                # stay occupied through those rows.
                db.execute('DELETE FROM snapshot_protections WHERE name = ?', (name,))
                db.execute('DELETE FROM roots WHERE name = ?', (name,))

    def _check_protect_support(self):
        if (self._blocks > MAX_PROTECT_BLOCKS or self._slots > MAX_PROTECT_SLOTS
                or self._block_size > MAX_PROTECT_BLOCK_SIZE):
            raise ValueError('volume geometry exceeds snapshot protection support')

    def _validate_protect_request(self, name, blocks, extra_slot_limit):
        self._check_protect_support()
        if not self._valid_root_name(name):
            raise ValueError('invalid snapshot name')
        if not isinstance(blocks, (list, tuple)) or not (
                1 <= len(blocks) <= MAX_PROTECT_BLOCKS_PER_CALL):
            raise ValueError('blocks must be a list or tuple of 1 to 8 logical block numbers')
        seen = set()
        normalized = []
        for block in blocks:
            if type(block) is not int or not 0 <= block < self._blocks:
                raise ValueError('logical block out of bounds')
            if block in seen:
                raise ValueError('blocks must contain distinct logical block numbers')
            seen.add(block)
            normalized.append(block)
        if type(extra_slot_limit) is not int or not (
                0 <= extra_slot_limit <= self._slots):
            raise ValueError('extra_slot_limit must be an integer between 0 and the slot count')
        return tuple(sorted(normalized))

    def _protect_root(self, db, name):
        """Resolve a protect entry's snapshot name with the shared identity rules."""
        kind = self._require_user_root(db, name)
        if kind != 'snapshot':
            raise ValueError(f'{name!r} is not a read-only snapshot')
        return kind

    def _find_outside_protection_copy(self, db, digest, original_addresses, retired):
        """A healthy, fully verified extent holding one content outside originals.

        Only segments that pass the ordinary read rules (retirement isolation plus
        full decode and digest check) are reusable. Mapping extents and materials
        already held by other protections are both candidates; the address set
        dedupes the same physical segment referenced from several places.
        """
        candidates = db.execute(
            'SELECT DISTINCT start, span, length, packed FROM mapping '
            'WHERE digest = ? ORDER BY start', (digest,)).fetchall()
        candidates += db.execute(
            'SELECT DISTINCT start, span, length, packed FROM protection_materials '
            'WHERE digest = ? ORDER BY start', (digest,)).fetchall()
        seen = set()
        for start, span, length, packed in candidates:
            address = (start, span)
            if address in seen or address in original_addresses:
                continue
            seen.add(address)
            if self._touches_retired(start, span, retired):
                continue
            if self._read_verified(start, length, packed, digest) is not None:
                return start, span, length, packed
        return None

    def _verify_protection_fault_coverage(self, selected, originals, materials):
        """Confirm loss of any one material segment leaves every block recoverable.

        Each protected block keeps its snapshot original and exactly one held
        redundancy on a segment outside every selected original address, so a
        single segment fault can never take both copies of a content group.
        The enumeration below checks that property over the planned graph.
        """
        addresses = set()
        for block in selected:
            item = originals[block]
            if item['row'] is None:
                continue
            addresses.add((item['row'][0], item['row'][1]))
            spec = materials[item['digest']]
            addresses.add((spec['start'], spec['span']))
        for failed in addresses:
            for block in selected:
                item = originals[block]
                if item['row'] is None:
                    continue  # a hole is the zero block and occupies no material
                original_address = (item['row'][0], item['row'][1])
                material_address = (materials[item['digest']]['start'],
                                    materials[item['digest']]['span'])
                surviving = [addr for addr in (original_address, material_address)
                              if addr != failed]
                if not surviving:
                    raise NoSpace('protection cannot cover the loss of one physical segment')

    def _plan_protection(self, db, name, selected, extra_slot_limit):
        """Read-only protection planning; returns the publish plan or a replay tuple."""
        self._protect_root(db, name)
        registered = tuple(row[0] for row in db.execute(
            'SELECT logical FROM protection_blocks WHERE name = ? ORDER BY logical',
            (name,)))
        if db.execute('SELECT 1 FROM snapshot_protections WHERE name = ?',
                      (name,)).fetchone() is not None:
            if set(registered) != set(selected):
                raise ValueError(
                    f'snapshot {name!r} is already protected for a different block set; '
                    'unprotect it before re-registering')
            return {'replay': registered}
        if (db.execute('SELECT COUNT(*) FROM snapshot_protections').fetchone()[0]
                >= MAX_PROTECTED_SNAPSHOTS):
            raise NoSpace('at most 4 snapshots may hold protection at once')

        retired = self._retired(db)
        zero_digest = sha256(bytes(self._block_size)).digest()
        # Follow the ordinary read rules for every mapped selected block:
        # retirement isolation first, then full decode and digest verification.
        originals = {}
        original_addresses = set()
        for block in selected:
            row = self._mapping_row(db, name, block)
            if row is None:
                # A hole is the full zero block: register its content digest and
                # hold no material or slots.
                originals[block] = {'row': None, 'digest': zero_digest, 'body': None}
                continue
            start, span, _length, _packed, digest = row
            if self._touches_retired(start, span, retired):
                raise RetiredMedia('extent includes a retired slot')
            body = self._read_row_verified(row)
            originals[block] = {'row': row, 'digest': digest, 'body': body}
            original_addresses.add((start, span))

        groups = {}
        for block in selected:
            item = originals[block]
            if item['row'] is not None:
                groups.setdefault(item['digest'], []).append(block)

        # One redundancy material per distinct non-hole content. Prefer a
        # verified copy outside ALL selected original segments; otherwise
        # encode the missing copy exactly like write() and pack it into slots
        # that were free, unreserved and unretired when the call began.
        materials = {}
        fresh_tasks = []
        fresh_specs = []
        new_slot_total = 0
        free_runs = list(self._free_runs(
            self._extents(db), self._reservations(db), retired))
        for digest in sorted(groups, key=lambda d: d.hex()):
            copy = self._find_outside_protection_copy(
                db, digest, original_addresses, retired)
            if copy is not None:
                start, span, length, packed = copy
                materials[digest] = {
                    'fresh': False, 'start': start, 'span': span,
                    'length': length, 'packed': packed, 'digest': digest}
                continue
            body = originals[groups[digest][0]]['body']
            compressed = zlib.compress(body)
            packed = len(compressed) < len(body)
            data = compressed if packed else body
            length = len(data)
            span = (length + self._slot_size - 1) // self._slot_size
            if new_slot_total + span > extra_slot_limit:
                raise NoSpace(
                    f'protection of {len(groups[digest])} block(s) needs {span} new slot(s) '
                    f'but extra_slot_limit leaves {extra_slot_limit - new_slot_total}')
            new_slot_total += span
            spec = {'fresh': True, 'start': None, 'span': span, 'length': length,
                    'packed': int(packed), 'digest': digest, 'data': data}
            materials[digest] = spec
            fresh_specs.append(spec)
            fresh_tasks.append(('prot', digest, span))

        placement = self._pack(fresh_tasks, free_runs) if fresh_tasks else {}
        if placement is None:
            raise NoSpace('no free run arrangement can hold the protection copies')
        for spec in fresh_specs:
            spec['start'] = placement[spec['digest']]

        self._verify_protection_fault_coverage(selected, originals, materials)

        registrations = []
        for block in selected:
            item = originals[block]
            if item['row'] is None:
                registrations.append((block, item['digest'], None))
            else:
                spec = materials[item['digest']]
                registrations.append((block, item['digest'], spec))
        return {'replay': None, 'selected': selected, 'registrations': registrations,
                'fresh_specs': fresh_specs, 'new_slot_total': new_slot_total}

    def protect_snapshot(self, name, blocks, *, extra_slot_limit, fault=None):
        """Add revocable single-segment fault protection to a read-only snapshot.

        Returns the ascending tuple of protected logical block numbers. Repeating
        the same snapshot and block set returns the existing tuple unchanged; a
        different set for the same name is a ValueError until unprotect.
        """
        selected = self._validate_protect_request(name, blocks, extra_slot_limit)
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                plan = self._plan_protection(db, name, selected, extra_slot_limit)
            if plan['replay'] is not None:
                return plan['replay']

            # Phase A: make every new redundancy extent durable in its planned
            # slots while nothing references it yet. Reused materials already
            # exist and are verified by the planner.
            if plan['fresh_specs']:
                with self.image.open('r+b') as file:
                    for spec in plan['fresh_specs']:
                        file.seek(spec['start'] * self._slot_size)
                        file.write(spec['data'])
                    file.flush()
                    os.fsync(file.fileno())
                # Read the fresh material back through the same verification
                # rules before the protection is allowed to take effect.
                for spec in plan['fresh_specs']:
                    if self._read_verified(
                            spec['start'], spec['length'], spec['packed'],
                            spec['digest']) is None:
                        raise IOError('written protection material fails its integrity check')

            # The materials are durable but the registration does not exist yet:
            # a process exiting here leaves the protection unregistered and the
            # orphaned bytes in unreferenced slots; the identical retry works.
            if fault is not None:
                fault('before_protection_publish')

            # Phase B: register the protection and every held material atomically.
            with self._transaction() as db:
                db.execute('INSERT INTO snapshot_protections(name) VALUES (?)', (name,))
                for block, digest, spec in plan['registrations']:
                    db.execute(
                        'INSERT INTO protection_blocks(name, logical, digest) '
                        'VALUES (?, ?, ?)', (name, block, digest))
                    if spec is not None:
                        db.execute(
                            'INSERT INTO protection_materials '
                            '(name, logical, start, span, length, packed, digest, fresh) '
                            'VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
                            (name, block, spec['start'], spec['span'], spec['length'],
                             spec['packed'], spec['digest'], int(spec['fresh'])))
            return selected

    def snapshot_protection(self, name):
        """The actually registered ascending block tuple for a snapshot, else ()."""
        self._check_protect_support()
        if not self._valid_root_name(name):
            raise ValueError('invalid snapshot name')
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._protect_root(db, name)
                return tuple(row[0] for row in db.execute(
                    'SELECT logical FROM protection_blocks WHERE name = ? ORDER BY logical',
                    (name,)))

    def unprotect_snapshot(self, name):
        """Remove a snapshot's protection; repeatable for an unprotected snapshot.

        Returns the ascending tuple that was registered (() when there was none).
        Material segments still referenced by ordinary roots or other protections
        remain occupied.
        """
        self._check_protect_support()
        if not self._valid_root_name(name):
            raise ValueError('invalid snapshot name')
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._protect_root(db, name)
                removed = tuple(row[0] for row in db.execute(
                    'SELECT logical FROM protection_blocks WHERE name = ? ORDER BY logical',
                    (name,)))
                db.execute('DELETE FROM snapshot_protections WHERE name = ?', (name,))
                return removed

    def _check_retention_support(self):
        if (self._blocks > MAX_RETENTION_BLOCKS or self._slots > MAX_RETENTION_SLOTS
                or self._block_size > MAX_RETENTION_BLOCK_SIZE):
            raise ValueError('volume geometry exceeds retention support')

    def _validate_retention_snapshots(self, snapshots):
        self._check_retention_support()
        if not isinstance(snapshots, (list, tuple)) or not (
                1 <= len(snapshots) <= MAX_RETENTION_SNAPSHOTS):
            raise ValueError('snapshots must be a list or tuple of 1 to 8 names')
        names, seen = [], set()
        for name in snapshots:
            if not self._valid_root_name(name):
                raise ValueError('invalid snapshot name')
            if name in seen:
                raise ValueError('snapshot names must be distinct')
            seen.add(name)
            names.append(name)
        return tuple(names)

    def _validate_required_blocks(self, required_blocks):
        if not isinstance(required_blocks, (list, tuple)) or not (
                1 <= len(required_blocks) <= MAX_RETENTION_REQUIRED_BLOCKS):
            raise ValueError('required_blocks must be a list or tuple of 1 to 8 blocks')
        blocks, seen = [], set()
        for block in required_blocks:
            if type(block) is not int or not 0 <= block < self._blocks:
                raise ValueError('logical block out of bounds')
            if block in seen:
                raise ValueError('required blocks must be distinct')
            seen.add(block)
            blocks.append(block)
        return tuple(blocks)

    def _validate_retention_writes(self, writes):
        if not isinstance(writes, (list, tuple)) or not (
                1 <= len(writes) <= MAX_RETENTION_WRITES):
            raise ValueError('writes must be a list or tuple of 1 to 4 (block, body) pairs')
        encoded, seen = [], set()
        for item in writes:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise ValueError('writes must contain (block, body) pairs')
            block, body = item
            if type(block) is not int or not 0 <= block < self._blocks:
                raise ValueError('logical block out of bounds')
            if block in seen:
                raise ValueError('duplicate logical block in batch')
            seen.add(block)
            if not isinstance(body, bytes) or len(body) != self._block_size:
                raise ValueError('write requires one complete logical block')
            compressed = zlib.compress(body)
            packed = len(compressed) < self._block_size
            data = compressed if packed else body
            length = len(data)
            span = (length + self._slot_size - 1) // self._slot_size
            encoded.append({'block': block, 'data': data, 'span': span,
                            'length': length, 'packed': int(packed),
                            'digest': sha256(body).digest()})
        return tuple(encoded)

    @staticmethod
    def _resolve_snapshot_names(db, names):
        for name in names:
            row = db.execute('SELECT kind FROM roots WHERE name = ?', (name,)).fetchone()
            if row is None:
                raise KeyError(name)
            if row[0] != 'snapshot':
                raise ValueError(f'{name!r} is not a read-only snapshot')

    def _read_extent_strict(self, start, length, packed, digest):
        """Verify one extent like ``_read_verified``, but let file OSError rise.

        Decode or digest failures return ``None`` (untrusted content); errors
        from open/seek/read are system failures and must reach the caller.
        """
        with self.image.open('rb') as file:
            file.seek(start * self._slot_size)
            data = file.read(length)
        try:
            body = zlib.decompress(data) if packed else data
        except zlib.error:
            return None
        if len(body) != self._block_size or sha256(body).digest() != digest:
            return None
        return body

    def _retention_block_readable(self, db, name, block, retired):
        """Whether one required block of one snapshot yields trusted bytes.

        Holes read as zero. A failed or retired original falls back to the
        snapshot's registered protection materials, exactly like ``read``;
        without a trusted result the block is not readable. System I/O errors
        from the image file propagate instead of being treated as corruption.
        """
        row = self._mapping_row(db, name, block)
        if row is None:
            return True
        start, span, length, packed, digest = row
        if not self._touches_retired(start, span, retired):
            if self._read_extent_strict(start, length, packed, digest) is not None:
                return True
        if db.execute('SELECT 1 FROM snapshot_protections WHERE name = ?',
                      (name,)).fetchone() is None:
            return False
        if db.execute('SELECT 1 FROM protection_blocks WHERE name = ? AND logical = ?',
                      (name, block)).fetchone() is None:
            return False
        materials = db.execute(
            'SELECT start, span, length, packed FROM protection_materials '
            'WHERE name = ? AND logical = ? ORDER BY id', (name, block)).fetchall()
        for mstart, mspan, mlength, mpacked in materials:
            if self._touches_retired(mstart, mspan, retired):
                continue
            if self._read_extent_strict(mstart, mlength, mpacked, digest) is not None:
                return True
        return False

    def recoverable_snapshots(self, snapshots, required_blocks):
        """Return, in input order, the snapshots that read every required block.

        Each named snapshot must be an existing read-only snapshot; the call is
        read-only with respect to volume content, snapshots and protections
        (interrupted-operation recovery still runs first, as for every access).
        """
        names = self._validate_retention_snapshots(snapshots)
        required = self._validate_required_blocks(required_blocks)
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._resolve_snapshot_names(db, names)
                retired = self._retired(db)
                result = []
                for name in names:
                    if all(self._retention_block_readable(db, name, block, retired)
                           for block in required):
                        result.append(name)
                return tuple(result)

    @staticmethod
    def _retention_slot_holders(db):
        """Map every occupied slot to the holders that keep it occupied.

        Holders are ``('m', root)`` mapping rows, ``('p', snapshot_name)``
        protection materials and ``('d', None)`` in-flight delta extensions.
        """
        holders = {}

        def add(start, span, holder):
            for slot in range(start, start + span):
                holders.setdefault(slot, set()).add(holder)

        for root, start, span in db.execute('SELECT root, start, span FROM mapping'):
            add(start, span, ('m', root))
        for name, start, span in db.execute(
                'SELECT name, start, span FROM protection_materials'):
            add(start, span, ('p', name))
        for start, span in db.execute('SELECT start, span FROM delta_extensions'):
            add(start, span, ('d', None))
        return holders

    @staticmethod
    def _retention_runs(slots, available):
        runs = []
        cursor = 0
        while cursor < slots:
            if cursor in available:
                start = cursor
                while cursor < slots and cursor in available:
                    cursor += 1
                runs.append((start, cursor - start))
            else:
                cursor += 1
        return tuple(runs)

    def _retention_place(self, encoded, runs, reclaim, quota):
        """Pack every encoded block into disjoint contiguous run regions.

        Returns ``{block: start_slot}`` or ``None``. A block whose region covers
        any reclaimed slot charges its full encoded byte length against
        ``quota`` (one block_size for the whole batch). Regions may span several
        adjacent free and released slots inside one run.
        """
        ordered = sorted(encoded, key=lambda item: (-item['span'], item['block']))
        placement = {}
        intervals = []

        def disjoint(start, span):
            return all(start + span <= lo or hi <= start for lo, hi in intervals)

        def search(index, quota_used):
            if index == len(ordered):
                return dict(placement)
            item = ordered[index]
            span, length, block = item['span'], item['length'], item['block']
            for run_start, run_len in runs:
                for offset in range(run_len - span + 1):
                    start = run_start + offset
                    if not disjoint(start, span):
                        continue
                    charged = any(slot in reclaim for slot in range(start, start + span))
                    next_quota = quota_used + (length if charged else 0)
                    if next_quota > quota:
                        continue
                    intervals.append((start, start + span))
                    placement[block] = start
                    found = search(index + 1, next_quota)
                    if found is not None:
                        return found
                    intervals.pop()
                    del placement[block]
            return None

        return search(0, 0)

    @staticmethod
    def _retention_holder_removable(holder, selected_set):
        kind, key = holder
        return kind in ('m', 'p') and key in selected_set

    def write_with_retention(self, writes, snapshots, required_blocks, *,
                             minimum, fault=None):
        """Reclaim the minimum snapshot set needed to commit a whole batch.

        Freshly judges snapshot recoverability for ``required_blocks`` under the
        volume lock, enumerates deletion sets against the retention bottom line
        and the reuse quota, picks the fewest deletions (input-position
        lexicographic tie break), journals overwritten old bytes in
        ``volume.retention`` (at most one block_size), syncs the batch and
        commits snapshot deletion together with the live mapping swap atomically.
        Returns the deleted snapshot names in input order.
        """
        self._check_retention_support()
        encoded = self._validate_retention_writes(writes)
        names = self._validate_retention_snapshots(snapshots)
        required = self._validate_required_blocks(required_blocks)
        if type(minimum) is not int or not 1 <= minimum <= len(names):
            raise ValueError('minimum must be an integer from 1 to len(snapshots)')
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._resolve_snapshot_names(db, names)
                retired = self._retired(db)
                available = {
                    name: all(self._retention_block_readable(db, name, block, retired)
                              for block in required)
                    for name in names}
                reserved_slots = set()
                for start, width in self._reservations(db):
                    reserved_slots.update(range(start, start + width))
                holders = self._retention_slot_holders(db)

                best = None
                for mask in range(1 << len(names)):
                    selected = tuple(i for i in range(len(names))
                                     if mask & (1 << i))
                    retained_available = sum(
                        1 for i in range(len(names))
                        if i not in selected and available[names[i]])
                    if retained_available < minimum:
                        continue
                    selected_set = {names[i] for i in selected}
                    reclaim = set()
                    free_slots = set()
                    for slot in range(self._slots):
                        if slot in retired or slot in reserved_slots:
                            continue
                        slot_holders = holders.get(slot)
                        if not slot_holders:
                            free_slots.add(slot)
                        elif all(self._retention_holder_removable(holder, selected_set)
                                 for holder in slot_holders):
                            reclaim.add(slot)
                    runs = self._retention_runs(
                        self._slots, free_slots | reclaim)
                    placement = self._retention_place(
                        encoded, runs, reclaim, self._block_size)
                    if placement is None:
                        continue
                    key = (len(selected), selected)
                    if best is None or key < best[0]:
                        best = (key, selected, placement, reclaim)
                if best is None:
                    raise NoSpace(
                        'no retention plan satisfies the bottom line, reuse '
                        'quota and whole-batch placement')
                _key, selected_positions, placement, reclaim = best
                selected_names = tuple(names[i] for i in selected_positions)

                plan_writes = []
                backup_specs = []
                backup_blob = b''
                # Journal the exact old bytes of every image range the batch
                # overwrites inside slots still held by the selected objects.
                # The placement quota bounds the total of these ranges by one
                # block_size, so volume.retention stays within its cap.
                for item in encoded:  # batch input order
                    start = placement[item['block']]
                    item['start'] = start
                    touches_reclaim = any(
                        slot in reclaim for slot in range(start, start + item['span']))
                    if touches_reclaim:
                        with self.image.open('rb') as file:
                            file.seek(start * self._slot_size)
                            original = file.read(item['length'])
                        if len(original) != item['length']:
                            raise IOError('retention source extent is truncated')
                        backup_offset = len(backup_blob)
                        backup_blob += original
                        backup_specs.append({
                            'block': item['block'],
                            'target_offset': start * self._slot_size,
                            'length': item['length'],
                            'backup_offset': backup_offset})
                    plan_writes.append({
                        'block': item['block'], 'start': start,
                        'span': item['span'], 'length': item['length'],
                        'packed': item['packed'], 'digest': item['digest'].hex()})
                if len(backup_blob) > self._block_size:
                    raise NoSpace('retention reuse journal exceeds one block size')
                plan = {'selected': list(selected_names),
                        'positions': list(selected_positions),
                        'writes': plan_writes, 'backup': backup_specs}
                plan_text = json.dumps(plan, separators=(',', ':'))

            # Phase A: the undo journal and the prepared decision metadata are
            # durable first; then every new extent is synced to its slots.
            if backup_blob:
                with self._retention_stage.open('wb') as stage:
                    stage.write(backup_blob)
                    stage.flush()
                    os.fsync(stage.fileno())
            with self._transaction() as db:
                db.execute('INSERT OR REPLACE INTO retention_state VALUES (1, ?, ?)',
                           ('prepared', plan_text))
            with self.image.open('r+b') as file:
                for item in encoded:
                    file.seek(item['start'] * self._slot_size)
                    file.write(item['data'])
                file.flush()
                os.fsync(file.fileno())
            if fault is not None:
                fault('before_retention_decision')

            # Phase B: snapshot exit and the whole live update take effect in
            # one atomic transaction, together with the durable decision mark.
            with self._transaction() as db:
                for name in selected_names:
                    db.execute('DELETE FROM snapshot_protections WHERE name = ?', (name,))
                    db.execute('DELETE FROM roots WHERE name = ?', (name,))
                for item in encoded:
                    db.execute("REPLACE INTO mapping VALUES ('live',?,?,?,?,?,?)",
                               (item['block'], item['start'], item['span'],
                                item['length'], item['packed'], item['digest']))
                db.execute('UPDATE retention_state SET phase = ? WHERE id = 1',
                           ('committed',))
            with self._transaction() as db:
                db.execute('DELETE FROM retention_state WHERE id = 1')
            with suppress(OSError):
                self._retention_stage.unlink()
            if fault is not None:
                fault('after_retention_decision')
            return selected_names

    def fork(self, name, *, base='live'):
        """Create a writable branch pinned to the current live or a snapshot."""
        self._check_fork_support()
        if not self._valid_root_name(name):
            raise ValueError('invalid fork name')
        if not isinstance(base, str) or base.startswith(_BASE_PREFIX) or base.startswith(_TRIAL_PREFIX):
            raise KeyError(base)
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                if db.execute('SELECT 1 FROM roots WHERE name = ?', (name,)).fetchone() is not None:
                    raise ValueError('root name is already in use')
                base_row = db.execute('SELECT kind FROM roots WHERE name = ?', (base,)).fetchone()
                if base_row is None:
                    raise KeyError(base)
                if base_row[0] == 'fork':
                    raise ValueError('a writable fork cannot be the base of another fork')
                if db.execute("SELECT COUNT(*) FROM roots WHERE kind = 'fork'").fetchone()[0] >= MAX_FORKS:
                    raise ValueError('the volume already holds the maximum number of forks')
                base_root, trial_root = self._base_root(name), self._trial_root(name)
                db.execute("INSERT INTO roots(name, kind) VALUES (?, 'fork')", (name,))
                db.execute("INSERT INTO roots(name, kind) VALUES (?, 'baseline')", (base_root,))
                db.execute("INSERT INTO roots(name, kind) VALUES (?, 'trial')", (trial_root,))
                db.execute('INSERT INTO mapping SELECT ?,logical,start,span,length,packed,digest '
                           'FROM mapping WHERE root = ?', (base_root, base))

    def discard_fork(self, name):
        """Abandon a fork, releasing its trial extents and pinned baseline."""
        self._check_fork_support()
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._require_fork(db, name)
                db.execute('DELETE FROM roots WHERE name IN (?, ?, ?)',
                           (name, self._base_root(name), self._trial_root(name)))

    def watch_fork(self, name, block):
        """Read a fork's fixed baseline and register a publish precondition."""
        self._check_fork_support()
        self._block(block)
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._require_fork(db, name)
                row = self._mapping_row(db, self._base_root(name), block)
                if row is None:
                    body = bytes(self._block_size)
                    digest = sha256(body).digest()
                else:
                    start, span, length, packed, digest = row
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
                existing = db.execute(
                    'SELECT 1 FROM fork_watches WHERE fork_name = ? AND logical = ?',
                    (name, block)).fetchone()
                if existing is None:
                    if db.execute('SELECT COUNT(*) FROM fork_watches WHERE fork_name = ?',
                                  (name,)).fetchone()[0] >= MAX_FORK_WATCHES:
                        raise ValueError('fork already holds the maximum number of read preconditions')
                    db.execute('INSERT INTO fork_watches VALUES (?,?,?)', (name, block, digest))
                return body

    @staticmethod
    def _extent_refcount(db, start, span):
        return db.execute('SELECT COUNT(*) FROM mapping WHERE start = ? AND span = ?',
                          (start, span)).fetchone()[0]

    def _verified_candidates(self, db, block, digest, retired):
        """Healthy, actually read-verified extents of one logical block's content."""
        candidates = []
        rows = db.execute(
            'SELECT DISTINCT start, span, length, packed FROM mapping '
            'WHERE logical = ? AND digest = ? ORDER BY start', (block, digest)).fetchall()
        for start, span, length, packed in rows:
            if self._touches_retired(start, span, retired):
                continue
            if self._read_verified(start, length, packed, digest) is not None:
                candidates.append((start, span, length, packed))
        return candidates

    def _plan_publish(self, db, info, free_runs, retired):
        """Find a slot arrangement for every merged block or return None.

        Per block the choices are: keep/share a verified version of the same
        logical content (zero slots), fresh encoding in an initially free run,
        or (for at most one block overall) rewriting the live extent in place.
        """
        options = {}
        for block, item in info.items():
            choices = [('share', cand) for cand in
                       self._verified_candidates(db, block, item['digest'], retired)]
            live_row = item['live_row']
            if live_row is not None:
                lstart, lspan, _llength, _lpacked, _ldigest = live_row
                if (not self._touches_retired(lstart, lspan, retired)
                        and self._extent_refcount(db, lstart, lspan) == 1
                        and item['span'] <= lspan):
                    choices.append(('inplace', (lstart, lspan)))
            choices.append(('fresh', item['span']))
            options[block] = choices
        ordered = sorted(info, key=lambda b: (len(options[b]), b))
        inplace_blocks = [b for b in ordered
                          if any(kind == 'inplace' for kind, _ in options[b])]
        # First disallow in-place reuse, then enable exactly one eligible block.
        result = self._search_with_inplace(options, ordered, None, free_runs)
        if result is None:
            for chosen in inplace_blocks:
                result = self._search_with_inplace(options, ordered, chosen, free_runs)
                if result is not None:
                    break
        if result is None:
            return None
        return self._finalize_plan(info, result)

    def _search_with_inplace(self, options, ordered, chosen, free_runs):
        chosen_share, fresh_tasks = {}, []

        def search(index, inplace_left):
            if index == len(ordered):
                placement = self._pack(list(fresh_tasks), free_runs)
                if placement is None:
                    return None
                plan = dict(chosen_share)
                for _kind, key, _size in fresh_tasks:
                    plan[key] = ('fresh', placement[key])
                return plan
            block = ordered[index]
            for kind, detail in options[block]:
                if kind == 'inplace' and (block != chosen or not inplace_left):
                    continue
                if kind == 'fresh':
                    fresh_tasks.append(('pub', block, detail))
                    found = search(index + 1, inplace_left)
                    fresh_tasks.pop()
                else:
                    chosen_share[block] = (kind, detail)
                    found = search(index + 1,
                                   0 if kind == 'inplace' else inplace_left)
                    del chosen_share[block]
                if found is not None:
                    return found
            return None

        return search(0, 1 if chosen is not None else 0)

    def _finalize_plan(self, info, decisions):
        entries = []
        for block in sorted(info):
            kind, detail = decisions[block]
            item = info[block]
            if kind == 'fresh':
                entries.append({'block': block, 'action': 'write', 'start': detail,
                                'span': item['span'], 'length': item['length'],
                                'packed': item['packed'], 'digest': item['digest'].hex()})
            elif kind == 'inplace':
                start, _span = detail
                entries.append({'block': block, 'action': 'inplace', 'start': start,
                                'span': item['span'], 'length': item['length'],
                                'packed': item['packed'], 'digest': item['digest'].hex()})
            else:
                start, span, length, packed = detail
                entries.append({'block': block, 'action': 'share', 'start': start,
                                'span': span, 'length': length, 'packed': packed,
                                'digest': item['digest'].hex()})
        return entries

    def _apply_publish_mapping(self, db, fork_name, entries):
        for entry in entries:
            if entry['action'] == 'retain':
                continue
            db.execute("REPLACE INTO mapping VALUES ('live',?,?,?,?,?,?)",
                       (entry['block'], entry['start'], entry['span'], entry['length'],
                        entry['packed'], bytes.fromhex(entry['digest'])))
        db.execute('DELETE FROM roots WHERE name IN (?, ?, ?)',
                   (fork_name, self._base_root(fork_name), self._trial_root(fork_name)))

    def _apply_publish_plan(self, db, plan):
        """Redo the durable image side of a 'committing' publish, then remap."""
        inplace = next((entry for entry in plan['entries']
                        if entry['action'] == 'inplace'), None)
        if inplace is not None:
            try:
                staged = self._publish_staging.read_bytes()
            except FileNotFoundError as error:
                raise IOError('interrupted fork publish is missing its staging file') from error
            if len(staged) < inplace['length']:
                raise IOError('interrupted fork publish staging file is truncated')
            with self.image.open('r+b') as file:
                file.seek(inplace['start'] * self._slot_size)
                file.write(staged[:inplace['length']])
                file.flush()
                os.fsync(file.fileno())
        # Fresh extents already hold their synced bytes in still-free slots.
        self._apply_publish_mapping(db, plan['fork'], plan['entries'])

    def publish_fork(self, name, *, fault=None):
        """Validate preconditions, merge every trial block and consume the fork."""
        self._check_fork_support()
        with self._locked():
            self._recover()
            self._recover_transfer()
            with self._transaction() as db:
                self._require_fork(db, name)
            base_root, trial_root = self._base_root(name), self._trial_root(name)
            with self._transaction() as db:
                retired = self._retired(db)
                watches = dict(db.execute(
                    'SELECT logical, digest FROM fork_watches WHERE fork_name = ?', (name,)))
                trial_blocks = tuple(block for (block,) in db.execute(
                    'SELECT logical FROM mapping WHERE root = ? ORDER BY logical',
                    (trial_root,)))
                affected = sorted(set(trial_blocks) | set(watches))

                def body_of(root, block):
                    row = self._mapping_row(db, root, block)
                    if row is None:
                        return bytes(self._block_size), None
                    if self._touches_retired(row[0], row[1], retired):
                        raise RetiredMedia('extent includes a retired slot')
                    return self._read_row_verified(row), row

                conflicts, info = [], {}
                for block in affected:
                    base_body, _ = body_of(base_root, block)
                    trial_row = self._mapping_row(db, trial_root, block)
                    trial_body = (self._read_row_verified(trial_row)
                                  if trial_row is not None else base_body)
                    live_body, live_row = body_of('live', block)
                    if watches.get(block) is not None and \
                            sha256(live_body).digest() != watches[block]:
                        conflicts.append(block)
                        continue
                    if trial_row is None:
                        continue
                    changed = tuple(i for i in range(self._block_size)
                                    if trial_body[i] != base_body[i])
                    if any(live_body[i] != base_body[i] for i in changed):
                        conflicts.append(block)
                        continue
                    merged = bytearray(live_body)
                    for i in changed:
                        merged[i] = trial_body[i]
                    merged = bytes(merged)
                    compressed = zlib.compress(merged)
                    packed = len(compressed) < len(merged)
                    data = compressed if packed else merged
                    info[block] = {
                        'body': merged, 'data': data,
                        'span': (len(data) + self._slot_size - 1) // self._slot_size,
                        'length': len(data), 'packed': int(packed),
                        'digest': sha256(merged).digest(), 'live_row': live_row}
                if conflicts:
                    raise ForkConflict(conflicts)
                free_runs = list(self._free_runs(
                    self._extents(db), self._reservations(db), retired))
                entries = self._plan_publish(db, info, free_runs, retired)
                if entries is None:
                    raise NoSpace('no slot arrangement can stage the fork publish')

            # Phase A: make every new extent durable while nothing references it.
            inplace_entry = next((entry for entry in entries
                                  if entry['action'] == 'inplace'), None)
            with self.image.open('r+b') as file:
                for entry in entries:
                    if entry['action'] != 'write':
                        continue
                    file.seek(entry['start'] * self._slot_size)
                    file.write(info[entry['block']]['data'])
                file.flush()
                os.fsync(file.fileno())
            if inplace_entry is not None:
                with self._publish_staging.open('wb') as file:
                    file.write(info[inplace_entry['block']]['data'])
                    file.flush()
                    os.fsync(file.fileno())
            plan = {'fork': name, 'entries': entries}
            with self._transaction() as db:
                db.execute('INSERT INTO publish_state VALUES (1,?,?,?)',
                           (name, 'staged', json.dumps(plan, separators=(',', ':'))))
            if fault is not None:
                fault('before_fork_publish')

            # Phase B: the decision becomes durable and takes effect atomically.
            with self._transaction() as db:
                db.execute("UPDATE publish_state SET phase = 'committing' WHERE id = 1")
            if inplace_entry is not None:
                with self.image.open('r+b') as file:
                    file.seek(inplace_entry['start'] * self._slot_size)
                    file.write(info[inplace_entry['block']]['data'])
                    file.flush()
                    os.fsync(file.fileno())
            with self._transaction() as db:
                self._apply_publish_mapping(db, name, entries)
                db.execute('DELETE FROM publish_state WHERE id = 1')
            with suppress(OSError):
                self._publish_staging.unlink()
            if fault is not None:
                fault('after_fork_publish')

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
            self._recover_transfer()
            with self._transaction() as db:
                db.executemany('INSERT OR IGNORE INTO retired_slots VALUES (?)',
                               ((slot,) for slot in slots))

    def retired_slots(self):
        """All retired slot numbers as an ascending tuple."""
        self._check_media_support()
        with self._locked():
            self._recover()
            self._recover_transfer()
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
            self._recover_transfer()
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
                protected = tuple(db.execute(
                    'SELECT DISTINCT start, span FROM protection_materials ORDER BY start'))
                plan = None
                for start, length in self._free_runs(extents, reservations, retired):
                    if length >= slots:
                        plan = (0, start, ())
                        break
                if plan is None:
                    plan = self._plan_defrag(extents, reservations, retired, slots, protected)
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

    def _plan_defrag(self, extents, reservations, retired, need, protected=()):
        """Cheapest (gap, moves) opening a run of need slots, or None.

        Extents keep their relative order and stay inside the segment bounded
        by the neighbouring reservations. Retired slots, and any extent that
        touches one, are uncrossable barriers: the damaged extent cannot move
        and healthy extents may never be relocated onto a retired slot.
        Protection materials are fixed at their physical addresses, so their
        intervals are barriers too: defragmentation never moves them and never
        relocates another extent across them. For a gap at g and a split after
        m extents, the left group must fit before g and the right group after
        g + need; each side's minimum moved width is a small knapsack-style DP
        over which extents stay put.
        """
        barriers = list(reservations)
        barriers.extend((slot, 1) for slot in retired)
        barriers.extend((start, width) for start, width in extents
                        if self._touches_retired(start, width, retired))
        barriers.extend(protected)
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
            self._recover_transfer()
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
            self._recover_transfer()
            with self._transaction() as db:
                if not db.execute('DELETE FROM reservations WHERE name = ?', (name,)).rowcount:
                    raise KeyError(name)

    def write_reserved(self, name, writes, *, fault=None):
        """Commit up to 8 blocks into a reservation's slots and consume it."""
        self._check_reservable()
        with self._locked():
            self._recover()
            self._recover_transfer()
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
            self._recover_transfer()
            # Phase 1: validate everything and resolve trusted sources, writing nothing.
            with self._transaction() as db:
                retired = self._retired(db)
                # all_extents is the full occupied set (including protection
                # materials) for placement accounting; rebuild only repairs
                # mapping-referenced extents, so selection resolves against
                # mapping intervals alone.
                all_extents = self._extents(db)
                mapping_extents = db.execute(
                    'SELECT DISTINCT start, span FROM mapping').fetchall()
                span_by_start = {start: span for start, span in mapping_extents}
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

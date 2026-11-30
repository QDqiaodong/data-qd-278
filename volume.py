"""Copy-on-write block mapping over a size-capped raw image."""

import os
import sqlite3
import zlib
from contextlib import closing, contextmanager
from hashlib import sha256
from pathlib import Path


class NoSpace(RuntimeError):
    pass


class Volume:
    def __init__(self, folder, *, blocks, block_size, slot_size, slots):
        if (any(type(n) is not int or n <= 0 for n in (blocks, block_size, slot_size, slots))
                or block_size % slot_size or slots > (2**63 - 1) // slot_size):
            raise ValueError('invalid block geometry')
        root = Path(folder)
        root.mkdir(exist_ok=True)
        self.image = root / 'volume.img'
        self._metadata = root / 'volume.sqlite'
        self._blocks, self._block_size, self._slot_size, self._slots = blocks, block_size, slot_size, slots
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

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self._metadata)) as db, db:
            db.execute('PRAGMA foreign_keys=ON')
            db.execute('BEGIN IMMEDIATE')
            yield db

    def _block(self, block):
        if type(block) is not int or not 0 <= block < self._blocks:
            raise ValueError('logical block out of bounds')

    @staticmethod
    def _extents(db):
        return tuple(db.execute('SELECT DISTINCT start, span FROM mapping ORDER BY start'))

    def layout(self):
        """Occupied extents as (first slot, number of slots), shared extents counted once."""
        with self._transaction() as db:
            return self._extents(db)

    def _allocate(self, db, span):
        cursor = 0
        for start, width in self._extents(db):
            if start - cursor >= span:
                return cursor
            cursor = start + width
        if self._slots - cursor >= span:
            return cursor
        raise NoSpace(f'no contiguous run of {span} slots')

    def write(self, block, body):
        self._block(block)
        if not isinstance(body, bytes) or len(body) != self._block_size:
            raise ValueError('write requires one complete logical block')
        compressed = zlib.compress(body)
        packed = len(compressed) < len(body)
        data = compressed if packed else body
        span = (len(data) + self._slot_size - 1) // self._slot_size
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
        with self._transaction() as db:
            db.execute('INSERT INTO roots VALUES (?)', (name,))
            db.execute("INSERT INTO mapping SELECT ?,logical,start,span,length,packed,digest FROM mapping WHERE root = 'live'", (name,))

    def drop(self, name):
        if name == 'live':
            raise ValueError('cannot drop the active volume')
        with self._transaction() as db:
            if not db.execute('DELETE FROM roots WHERE name = ?', (name,)).rowcount:
                raise KeyError(name)

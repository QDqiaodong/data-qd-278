"""Tests for recoverable snapshot queries and retention-bounded batch writes."""

import os
import sqlite3
import subprocess
import sys
import unittest
import zlib
from pathlib import Path
from tempfile import TemporaryDirectory

from volume import NoSpace, RetiredMedia, Volume

PROJECT = os.path.dirname(os.path.abspath(__file__))

S1_GEOM = dict(blocks=8, block_size=32, slot_size=16, slots=8)
S2_GEOM = dict(blocks=8, block_size=32, slot_size=16, slots=8)
S3_GEOM = dict(blocks=8, block_size=32, slot_size=16, slots=6)

OLD_A_BODY = b'O' * 32
OLD_B_BODY = b'Q' * 32
NEWEST_BODY = b'Z' * 32
BATCH2 = bytes((0x11,)) * 32          # 11 compressed bytes -> one slot
BATCH3 = bytes((0x22,)) * 32          # 11 compressed bytes -> one slot
BATCH4 = bytes((i * 3 + 1) % 256 for i in range(32))  # incompressible -> two slots


def _connect(volume):
    return sqlite3.connect(volume._metadata)


def add_root(volume, name, kind='snapshot'):
    with _connect(volume) as db:
        db.execute('INSERT OR IGNORE INTO roots(name, kind) VALUES (?, ?)', (name, kind))


def put_mapping(volume, root, block, start, span, length, packed, digest):
    with _connect(volume) as db:
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('INSERT OR REPLACE INTO mapping VALUES (?,?,?,?,?,?,?)',
                   (root, block, start, span, length, int(packed), digest))


def put_reservation(volume, name, start, slots):
    with _connect(volume) as db:
        db.execute('INSERT INTO reservations(name, start, slots) VALUES (?, ?, ?)',
                   (name, start, slots))


def write_compressed_slot(volume, body, slot):
    with volume.image.open('r+b') as handle:
        handle.seek(slot * volume._slot_size)
        handle.write(zlib.compress(body))
        handle.flush()
        os.fsync(handle.fileno())


def digest(body):
    import hashlib
    return hashlib.sha256(body).digest()


def build_scene1(folder, *, protect=True, corrupt=True):
    """The first acceptance layout (8 slots / 16-byte slots / 32-byte blocks).

    Slots 0 and 2 hold the two one-slot old blocks jointly and exclusively
    referenced by old-a and old-b; slot 1 is the fixed 'pin' reservation.
    newest and live share the raw two-slot block at [3,5); the same logical
    content has a compact one-slot verified copy at slot 5 held by live block 1.
    Protecting newest block 0 reuses that copy at zero new occupancy; corrupting
    slot 3 then forces recovery through the protection material.
    """
    volume = Volume(folder, **S1_GEOM)
    with volume.image.open('r+b') as handle:
        handle.seek(0)
        handle.write(zlib.compress(OLD_A_BODY))          # slot 0
        handle.seek(2 * 16)
        handle.write(zlib.compress(OLD_B_BODY))          # slot 2
        handle.seek(3 * 16)
        handle.write(NEWEST_BODY)                       # slots 3-4 raw
        handle.seek(5 * 16)
        handle.write(zlib.compress(NEWEST_BODY))         # slot 5 compact copy
        handle.flush()
        os.fsync(handle.fileno())
    for name in ('old-a', 'old-b', 'newest'):
        add_root(volume, name)
    d_a, d_b, d_z = digest(OLD_A_BODY), digest(OLD_B_BODY), digest(NEWEST_BODY)
    for root in ('old-a', 'old-b'):
        put_mapping(volume, root, 0, 0, 1, 11, 1, d_a)
        put_mapping(volume, root, 1, 2, 1, 11, 1, d_b)
    put_mapping(volume, 'live', 0, 3, 2, 32, 0, d_z)
    put_mapping(volume, 'newest', 0, 3, 2, 32, 0, d_z)
    put_mapping(volume, 'live', 1, 5, 1, 11, 1, d_z)
    put_reservation(volume, 'pin', 1, 1)
    if protect:
        self_result = volume.protect_snapshot('newest', [0], extra_slot_limit=0)
        assert self_result == (0,), self_result
    if corrupt:
        with volume.image.open('r+b') as handle:
            handle.seek(3 * 16)
            handle.write(b'X' * 16)
            handle.flush()
            os.fsync(handle.fileno())
    return volume


SCENE1_WRITES = [(2, BATCH2), (3, BATCH3), (4, BATCH4)]
SCENE1_NAMES = ['old-a', 'old-b', 'newest']
SCENE1_REQUIRED = [0]

RETENTION_CRASH_SCRIPT = '''
import os, sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
folder, target = sys.argv[2], sys.argv[3]
volume = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=8)
def fault(event):
    if event == target:
        os._exit(0)
volume.write_with_retention(
    [(2, bytes((0x11,)) * 32),
     (3, bytes((0x22,)) * 32),
     (4, bytes((i * 3 + 1) % 256 for i in range(32)))],
    ['old-a', 'old-b', 'newest'], [0], minimum=1, fault=fault)
raise SystemExit('fault callback did not exit')
'''


def run_retention_crash(folder, event):
    return subprocess.run(
        [sys.executable, '-I', '-c', RETENTION_CRASH_SCRIPT,
         PROJECT, folder, event],
        capture_output=True, text=True)


class RecoverableQueryTests(unittest.TestCase):
    def test_scene1_protected_corrupt_newest_is_recoverable_then_unprotected_drops(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            self.assertEqual(volume.layout(),
                             ((0, 1), (2, 1), (3, 2), (5, 1)))
            self.assertEqual(
                volume.recoverable_snapshots(SCENE1_NAMES, SCENE1_REQUIRED),
                ('old-a', 'old-b', 'newest'))
            # The damaged raw original is served from the protection material
            # (the verified compact copy at slot 5).
            self.assertEqual(volume.read(0, root='newest'), NEWEST_BODY)

            volume.unprotect_snapshot('newest')
            self.assertEqual(volume.snapshot_protection('newest'), ())
            # The slot-5 copy is still held by the ordinary live mapping;
            # physical occupancy is exactly the mapped extents.
            self.assertEqual(volume.layout(),
                             ((0, 1), (2, 1), (3, 2), (5, 1)))
            self.assertEqual(
                volume.recoverable_snapshots(SCENE1_NAMES, SCENE1_REQUIRED),
                ('old-a', 'old-b'))

    def test_query_preserves_order_and_continues_after_excluded_snapshot(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=8)
            volume.write(0, b'A' * 32)
            volume.snapshot('s1')
            volume.write(0, bytes(range(32)))
            volume.snapshot('s2')
            volume.write(0, b'C' * 32)
            volume.snapshot('s3')
            # Damage s2's original extent (the bytes range write is two slots).
            row = None
            with _connect(volume) as db:
                row = db.execute(
                    "SELECT start FROM mapping WHERE root='s2' AND logical=0").fetchone()
            self.assertIsNotNone(row)
            with volume.image.open('r+b') as handle:
                handle.seek(row[0] * 16)
                handle.write(b'Z' * 32)
            result = volume.recoverable_snapshots(('s3', 's2', 's1'), [0])
            # Input order is preserved; the corrupt middle snapshot is excluded.
            self.assertEqual(result, ('s3', 's1'))

    def test_query_is_read_only(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            image_before = volume.image.read_bytes()
            layout_before = volume.layout()
            protection_before = volume.snapshot_protection('newest')
            self.assertEqual(
                volume.recoverable_snapshots(SCENE1_NAMES, SCENE1_REQUIRED),
                ('old-a', 'old-b', 'newest'))
            self.assertEqual(volume.image.read_bytes(), image_before)
            self.assertEqual(volume.layout(), layout_before)
            self.assertEqual(volume.snapshot_protection('newest'), protection_before)
            self.assertFalse((Path(tmp) / 'volume.retention').exists())

    def test_system_io_error_propagates_instead_of_excluding_snapshot(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp)
            volume.image = Path(tmp) / 'missing-image.img'
            with self.assertRaises(OSError):
                volume.recoverable_snapshots(['old-a'], [0])
            # The retention entry judges availability through the same strict
            # path before anything is persisted.
            with self.assertRaises(OSError):
                volume.write_with_retention(
                    [(2, BATCH2)], ['old-a'], [0], minimum=1)
            self.assertFalse((Path(tmp) / 'volume.retention').exists())

    def test_query_validation_and_name_resolution(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=8)
            volume.write(0, b'x' * 32)
            volume.snapshot('snap')
            volume.fork('branch', base='snap')
            good_required = [0]
            bad_snapshot_lists = [
                'snap', None, [], ['snap'] * 9,
                ['live'], [''], ['bad name'], ['x' * 65], ['#base#snap'],
                [123], [None], ['snap', 'snap'],
            ]
            for bad in bad_snapshot_lists:
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        volume.recoverable_snapshots(bad, good_required)
            bad_required = [[], [0] * 9, [0, 0], [-1], [8], [True], [1.0],
                            '01', {0}, [None], [0, 1, 2, 3, 4, 5, 6, 7, 8]]
            for bad in bad_required:
                with self.subTest(bad=bad):
                    with self.assertRaises(ValueError):
                        volume.recoverable_snapshots(['snap'], bad)
            # A well-formed but absent name is KeyError; a fork is ValueError.
            with self.assertRaises(KeyError):
                volume.recoverable_snapshots(['absent'], [0])
            with self.assertRaises(ValueError):
                volume.recoverable_snapshots(['branch'], [0])
            # list and tuple inputs both accepted.
            self.assertEqual(
                volume.recoverable_snapshots(('snap',), (0,)), ('snap',))

    def test_geometry_gates(self):
        with TemporaryDirectory() as tmp:
            big = Volume(tmp, blocks=4097, block_size=32, slot_size=16, slots=8)
            with self.assertRaises(ValueError):
                big.recoverable_snapshots(['s'], [0])
            with self.assertRaises(ValueError):
                big.write_with_retention([(0, b'x' * 32)], ['s'], [0], minimum=1)
        with TemporaryDirectory() as tmp:
            big = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=513)
            with self.assertRaises(ValueError):
                big.recoverable_snapshots(['s'], [0])
        with TemporaryDirectory() as tmp:
            big = Volume(tmp, blocks=1, block_size=2 ** 20 + 1,
                         slot_size=2 ** 20 + 1, slots=1)
            with self.assertRaises(ValueError):
                big.recoverable_snapshots(['s'], [0])
        # Exactly the supported maxima open and validate.
        with TemporaryDirectory() as tmp:
            ok = Volume(tmp, blocks=4096, block_size=2 ** 20,
                        slot_size=2 ** 20, slots=512)
            ok.snapshot('s')
            self.assertEqual(ok.recoverable_snapshots(['s'], [0]), ('s',))


class RetentionValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.folder = self.tmp.name
        self.volume = Volume(self.folder, **S1_GEOM)
        self.volume.write(0, b'a' * 32)
        self.volume.snapshot('s')

    def tearDown(self):
        self.tmp.cleanup()

    def test_writes_validation(self):
        body = b'x' * 32
        bad_writes = [
            [], [(0, body)] * 5,
            [(0, body), (0, body)],
            [(8, body)], [(-1, body)],
            [(0, b'short')], [(0, bytearray(32))],
            [(0,)], [0, body], 'nope',
            [(0, body), (1, body), (2, body), (3, body), (4, body)],
        ]
        for bad in bad_writes:
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    self.volume.write_with_retention(
                        bad, ['s'], [0], minimum=1)
        # Four distinct blocks are within the supported batch size and fit the
        # fresh volume's free run; the no-deletion plan commits.
        deleted = self.volume.write_with_retention(
            [(0, body), (1, body), (2, body), (3, body)],
            ['s'], [0], minimum=1)
        self.assertEqual(deleted, ())
        for block in range(4):
            self.assertEqual(self.volume.read(block), body)
        # The snapshot still pins its original block 0 bytes.
        self.assertEqual(self.volume.read(0, root='s'), b'a' * 32)

    def test_minimum_validation(self):
        for bad_min in (0, 2, -1, '1', True, 1.0, None):
            with self.subTest(bad_min=bad_min):
                with self.assertRaises(ValueError):
                    self.volume.write_with_retention(
                        [(0, b'x' * 32)], ['s'], [0], minimum=bad_min)

    def test_name_and_block_validation_in_write(self):
        with self.assertRaises(KeyError):
            self.volume.write_with_retention(
                [(0, b'x' * 32)], ['missing'], [0], minimum=1)
        self.volume.fork('f', base='s')
        with self.assertRaises(ValueError):
            self.volume.write_with_retention(
                [(0, b'x' * 32)], ['f'], [0], minimum=1)
        with self.assertRaises(ValueError):
            self.volume.write_with_retention(
                [(0, b'x' * 32)], ['s'], [8], minimum=1)
        with self.assertRaises(ValueError):
            self.volume.write_with_retention(
                [(0, b'x' * 32)], ['s', 's'], [0], minimum=1)


class Scene1AcceptanceTests(unittest.TestCase):
    def test_unprotected_state_refuses_batch_without_change(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            volume.unprotect_snapshot('newest')
            image_before = volume.image.read_bytes()
            layout_before = volume.layout()
            roots_before = self._roots(volume)
            with self.assertRaises(NoSpace):
                volume.write_with_retention(
                    SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1)
            self.assertEqual(volume.image.read_bytes(), image_before)
            self.assertEqual(volume.layout(), layout_before)
            self.assertEqual(self._roots(volume), roots_before)
            self.assertEqual(volume.reservation('pin'), (1, 1))
            self.assertFalse((Path(tmp) / 'volume.retention').exists())
            with _connect(volume) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM retention_state').fetchone()[0], 0)

    @staticmethod
    def _roots(volume):
        with _connect(volume) as db:
            return tuple(db.execute('SELECT name, kind FROM roots ORDER BY name'))

    def test_protected_state_deletes_only_old_pair_and_commits_batch(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            deleted = volume.write_with_retention(
                SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1)
            self.assertEqual(deleted, ('old-a', 'old-b'))
            # The whole batch is live and readable.
            self.assertEqual(volume.read(2), BATCH2)
            self.assertEqual(volume.read(3), BATCH3)
            self.assertEqual(volume.read(4), BATCH4)
            # The selected snapshots and their mappings are gone.
            for name in ('old-a', 'old-b'):
                with self.assertRaises(KeyError):
                    volume.read(0, root=name)
                with self.assertRaises(KeyError):
                    volume.snapshot_protection(name)
            # newest survives with its protection and recovers its damaged block.
            self.assertEqual(volume.snapshot_protection('newest'), (0,))
            self.assertEqual(volume.read(0, root='newest'), NEWEST_BODY)
            # The damaged shared live/newest original at [3,5) is untouched by
            # a batch that only writes logical blocks 2, 3 and 4.
            with self.assertRaises(IOError):
                volume.read(0)
            # The fixed pin reservation and image length survive.
            self.assertEqual(volume.reservation('pin'), (1, 1))
            self.assertEqual(volume.image.stat().st_size, 8 * 16)
            # Staging and recovery metadata are cleaned on the normal path.
            self.assertFalse((Path(tmp) / 'volume.retention').exists())
            with _connect(volume) as db:
                self.assertEqual(
                    db.execute('SELECT COUNT(*) FROM retention_state').fetchone()[0], 0)
            # Reopen sees the committed state.
            reopened = Volume(tmp, **S1_GEOM)
            self.assertEqual(reopened.read(2), BATCH2)
            self.assertEqual(reopened.read(3), BATCH3)
            self.assertEqual(reopened.read(4), BATCH4)
            self.assertEqual(reopened.read(0, root='newest'), NEWEST_BODY)
            self.assertEqual(reopened.reservation('pin'), (1, 1))
            with self.assertRaises(KeyError):
                reopened.read(0, root='old-a')

    def test_fork_based_on_old_a_pins_slots_then_discard_allows_success(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            volume.fork('branch', base='old-a')
            # The fork's fixed baseline still references slots 0 and 2, so the
            # old pair's slots are not reclaimable and the batch cannot place.
            before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.write_with_retention(
                    SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1)
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.read(0, root='old-a'), OLD_A_BODY)
            self.assertEqual(volume.read(1, root='old-b'), OLD_B_BODY)
            # Abandoning the branch releases its fixed baseline references.
            volume.discard_fork('branch')
            deleted = volume.write_with_retention(
                SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1)
            self.assertEqual(deleted, ('old-a', 'old-b'))
            self.assertEqual(volume.read(2), BATCH2)
            self.assertEqual(volume.read(3), BATCH3)
            self.assertEqual(volume.read(4), BATCH4)
            self.assertEqual(volume.read(0, root='newest'), NEWEST_BODY)
            self.assertEqual(volume.reservation('pin'), (1, 1))

    def test_fault_hooks_fire_at_the_two_named_points(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            events = []
            deleted = volume.write_with_retention(
                SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1,
                fault=lambda event: events.append(event))
            self.assertEqual(events,
                             ['before_retention_decision',
                              'after_retention_decision'])
            self.assertEqual(deleted, ('old-a', 'old-b'))

    def test_raising_fault_at_first_point_recovers_then_retry_succeeds(self):
        with TemporaryDirectory() as tmp:
            volume = build_scene1(tmp, protect=True, corrupt=True)
            events = []

            def bomb(event):
                events.append(event)
                raise RuntimeError('simulated exit failure')

            with self.assertRaises(RuntimeError):
                volume.write_with_retention(
                    SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED,
                    minimum=1, fault=bomb)
            self.assertEqual(events, ['before_retention_decision'])
            journal = Path(tmp) / 'volume.retention'
            self.assertTrue(journal.exists())
            self.assertLessEqual(journal.stat().st_size, 32)
            # The next access (same instance) undoes the prepared overwrite.
            self.assertEqual(
                volume.recoverable_snapshots(SCENE1_NAMES, SCENE1_REQUIRED),
                ('old-a', 'old-b', 'newest'))
            self.assertFalse(journal.exists())
            self.assertEqual(volume.read(0, root='old-a'), OLD_A_BODY)
            self.assertEqual(volume.read(1, root='old-b'), OLD_B_BODY)
            # The identical request now completes.
            deleted = volume.write_with_retention(
                SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1)
            self.assertEqual(deleted, ('old-a', 'old-b'))
            self.assertEqual(volume.read(2), BATCH2)
            self.assertEqual(volume.read(4), BATCH4)


class Scene2QuotaTests(unittest.TestCase):
    """Three jointly held separated reclaim slots vs the 32-byte reuse quota."""

    def build(self, folder):
        volume = Volume(folder, **S2_GEOM)
        old_bodies = [b'o' * 32, b'p' * 32, b'q' * 32]
        for body, slot in zip(old_bodies, (0, 3, 6)):
            write_compressed_slot(volume, body, slot)
        for name in ('old-a', 'old-b', 'keep', 'bystander'):
            add_root(volume, name)
        old_digests = [digest(body) for body in old_bodies]
        for root in ('old-a', 'old-b'):
            for block, (slot, d) in enumerate(zip((0, 3, 6), old_digests)):
                put_mapping(volume, root, block, slot, 1, 11, 1, d)
        write_compressed_slot(volume, b'k' * 32, 7)
        put_mapping(volume, 'keep', 3, 7, 1, 11, 1, digest(b'k' * 32))
        for slot, body, block in ((2, b'b' * 32, 4), (4, b'c' * 32, 5),
                                  (5, b'd' * 32, 6)):
            write_compressed_slot(volume, body, slot)
            put_mapping(volume, 'bystander', block, slot, 1, 11, 1, digest(body))
        put_reservation(volume, 'iso', 1, 1)
        return volume

    def test_quota_refusal_then_reservation_cancel_succeeds(self):
        writes = [(5, BATCH2), (6, BATCH3), (7, bytes((0x33,)) * 32)]
        names = ['old-a', 'old-b', 'keep']
        with TemporaryDirectory() as tmp:
            volume = self.build(tmp)
            self.assertEqual(volume.layout(),
                             ((0, 1), (2, 1), (3, 1), (4, 1), (5, 1),
                              (6, 1), (7, 1)))
            image_before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.write_with_retention(writes, names, [0], minimum=1)
            self.assertEqual(volume.image.read_bytes(), image_before)
            self.assertEqual(volume.reservation('iso'), (1, 1))
            self.assertEqual(
                volume.recoverable_snapshots(names, [0]),
                ('old-a', 'old-b', 'keep'))

            volume.cancel_reservation('iso')
            deleted = volume.write_with_retention(writes, names, [0], minimum=1)
            self.assertEqual(deleted, ('old-a', 'old-b'))
            self.assertEqual(volume.read(5), BATCH2)
            self.assertEqual(volume.read(6), BATCH3)
            self.assertEqual(volume.read(7), bytes((0x33,)) * 32)
            # The in-group anchor and the out-of-group bystander survive intact.
            self.assertEqual(volume.read(3, root='keep'), b'k' * 32)
            self.assertEqual(volume.read(4, root='bystander'), b'b' * 32)
            self.assertEqual(volume.read(5, root='bystander'), b'c' * 32)
            self.assertEqual(volume.read(6, root='bystander'), b'd' * 32)
            with self.assertRaises(KeyError):
                volume.read(0, root='old-a')
            self.assertFalse((Path(tmp) / 'volume.retention').exists())
            reopened = Volume(tmp, **S2_GEOM)
            self.assertEqual(reopened.read(5), BATCH2)
            self.assertEqual(reopened.read(7), bytes((0x33,)) * 32)
            self.assertEqual(reopened.read(3, root='keep'), b'k' * 32)
            self.assertEqual(reopened.read(4, root='bystander'), b'b' * 32)


class Scene3SelectionOrderTests(unittest.TestCase):
    """Free capacity deletes nothing; equal single-deletion plans pick earlier."""

    def build_full(self, folder):
        volume = Volume(folder, **S3_GEOM)
        first_body = b'F' * 32
        second_body = b'S' * 32
        live_body = b'L' * 32
        write_compressed_slot(volume, first_body, 0)
        write_compressed_slot(volume, second_body, 1)
        write_compressed_slot(volume, live_body, 2)
        add_root(volume, 'first')
        add_root(volume, 'second')
        put_mapping(volume, 'first', 0, 0, 1, 11, 1, digest(first_body))
        put_mapping(volume, 'second', 0, 1, 1, 11, 1, digest(second_body))
        put_mapping(volume, 'live', 2, 2, 1, 11, 1, digest(live_body))
        return volume

    def test_free_capacity_needs_no_deletion(self):
        with TemporaryDirectory() as tmp:
            volume = self.build_full(tmp)
            # Slots 3,4,5 are a healthy free run; one one-slot block fits.
            deleted = volume.write_with_retention(
                [(4, b'N' * 32)], ['first', 'second'], [0], minimum=1)
            self.assertEqual(deleted, ())
            with _connect(volume) as db:
                self.assertEqual(
                    db.execute("SELECT COUNT(*) FROM roots WHERE name IN ('first','second')")
                    .fetchone()[0], 2)
            self.assertEqual(volume.read(4), b'N' * 32)
            self.assertEqual(volume.read(0, root='first'), b'F' * 32)
            self.assertEqual(volume.read(0, root='second'), b'S' * 32)

    def test_tie_break_picks_input_earlier_snapshot(self):
        with TemporaryDirectory() as tmp:
            volume = self.build_full(tmp)
            volume.write_with_retention(
                [(4, b'N' * 32)], ['first', 'second'], [0], minimum=1)
            # Consume the last two free slots with ordinary live writes.
            volume.write(5, b'5' * 32)
            volume.write(6, b'6' * 32)
            self.assertEqual(
                volume.layout(),
                ((0, 1), (1, 1), (2, 1), (3, 1), (4, 1), (5, 1)))
            deleted = volume.write_with_retention(
                [(7, b'M' * 32)], ['first', 'second'], [0], minimum=1)
            self.assertEqual(deleted, ('first',))
            with self.assertRaises(KeyError):
                volume.read(0, root='first')
            self.assertEqual(volume.read(0, root='second'), b'S' * 32)
            self.assertEqual(volume.read(7), b'M' * 32)
            self.assertEqual(volume.image.stat().st_size, 6 * 16)
            self.assertFalse((Path(tmp) / 'volume.retention').exists())


class RetentionEdgeCaseTests(unittest.TestCase):
    def test_retired_original_still_counts_with_working_protection(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=12)
            body = bytes((i * 7 + 3) % 256 for i in range(32))
            volume.write(0, body)               # incompressible -> [0,2)
            volume.snapshot('cp')
            volume.protect_snapshot('cp', [0], extra_slot_limit=2)
            volume.retire_slots([0])
            self.assertEqual(volume.recoverable_snapshots(['cp'], [0]), ('cp',))
            volume.unprotect_snapshot('cp')
            self.assertEqual(volume.recoverable_snapshots(['cp'], [0]), ())
            with self.assertRaises(RetiredMedia):
                volume.read(0, root='cp')

    def test_deleting_a_protected_snapshot_releases_its_materials(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=8)
            cp_body = bytes((i * 5 + 1) % 256 for i in range(32))
            volume.write(0, cp_body)           # cp original [0,2)
            volume.snapshot('cp')
            volume.protect_snapshot('cp', [0], extra_slot_limit=2)  # material [2,2)
            volume.write(0, b'L' * 32)          # live moves to slot 4
            volume.write(1, b'K' * 32)          # live block 1 at slot 5
            volume.snapshot('keep')
            volume.write(2, b'X' * 32)          # fill slot 6
            volume.write(3, b'Y' * 32)          # fill slot 7
            big = bytes((i * 9 + 2) % 256 for i in range(32))  # span 2, 32 bytes
            deleted = volume.write_with_retention(
                [(4, big)], ['cp', 'keep'], [1], minimum=1)
            self.assertEqual(deleted, ('cp',))
            self.assertEqual(volume.read(4), big)
            self.assertEqual(volume.read(1, root='keep'), b'K' * 32)
            self.assertEqual(volume.read(0, root='keep'), b'L' * 32)
            with self.assertRaises(KeyError):
                volume.read(0, root='cp')
            self.assertFalse((Path(tmp) / 'volume.retention').exists())
            # Both the cp original pair and its protection material pair are free;
            # the released material run [2,4) takes a two-slot reservation.
            self.assertEqual(volume.reserve('after', 2, move_limit=0), (2, 2))
            reopened = Volume(tmp, **S1_GEOM)
            self.assertEqual(reopened.read(4), big)
            self.assertEqual(reopened.read(1, root='keep'), b'K' * 32)
            self.assertEqual(reopened.reservation('after'), (2, 2))


class RetentionCrashProcessTests(unittest.TestCase):
    def _crash_and_check(self, event):
        with TemporaryDirectory() as tmp:
            opened = build_scene1(tmp, protect=True, corrupt=True)
            pre_image = opened.image.read_bytes()
            journal = Path(tmp) / 'volume.retention'
            result = run_retention_crash(tmp, event)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(result.stderr.strip())

            if event == 'before_retention_decision':
                # The journal of overwritten old bytes is the only extra data
                # file and stays within one block_size.
                self.assertTrue(journal.exists())
                self.assertLessEqual(journal.stat().st_size, 32)
                # The pre-existing instance recovers on its next access.
                self.assertEqual(
                    opened.recoverable_snapshots(SCENE1_NAMES, SCENE1_REQUIRED),
                    ('old-a', 'old-b', 'newest'))
                self.assertFalse(journal.exists())
                with _connect(opened) as db:
                    self.assertEqual(
                        db.execute('SELECT COUNT(*) FROM retention_state').fetchone()[0], 0)
                # Every byte of the ranges this batch overwrote is restored;
                # orphan bytes in the formerly free slots may remain.
                self.assertEqual(opened.image.read_bytes()[:96], pre_image[:96])
                self.assertEqual(opened.read(0, root='old-a'), OLD_A_BODY)
                self.assertEqual(opened.read(1, root='old-b'), OLD_B_BODY)
                self.assertEqual(opened.read(0, root='newest'), NEWEST_BODY)
                self.assertEqual(opened.reservation('pin'), (1, 1))
                # The identical request can be retried on the open instance.
                deleted = opened.write_with_retention(
                    SCENE1_WRITES, SCENE1_NAMES, SCENE1_REQUIRED, minimum=1)
                self.assertEqual(deleted, ('old-a', 'old-b'))
                self.assertEqual(opened.read(2), BATCH2)
                self.assertEqual(opened.read(3), BATCH3)
                self.assertEqual(opened.read(4), BATCH4)
                self.assertEqual(opened.read(0, root='newest'), NEWEST_BODY)
                self.assertEqual(opened.reservation('pin'), (1, 1))
                self.assertFalse(journal.exists())
            else:
                # The decision and cleanup are durable before the hook exits.
                self.assertFalse(journal.exists())
                with _connect(opened) as db:
                    self.assertEqual(
                        db.execute('SELECT COUNT(*) FROM retention_state').fetchone()[0], 0)
                # The pre-existing instance directly serves the committed group.
                self.assertEqual(opened.read(2), BATCH2)
                self.assertEqual(opened.read(3), BATCH3)
                self.assertEqual(opened.read(4), BATCH4)
                for name in ('old-a', 'old-b'):
                    with self.assertRaises(KeyError):
                        opened.read(0, root=name)
                self.assertEqual(opened.read(0, root='newest'), NEWEST_BODY)
                self.assertEqual(opened.snapshot_protection('newest'), (0,))
                self.assertEqual(opened.reservation('pin'), (1, 1))
            self.assertEqual(opened.image.stat().st_size, 8 * 16)
            # A freshly reopened instance converges on the same state.
            reopened = Volume(tmp, **S1_GEOM)
            self.assertEqual(reopened.reservation('pin'), (1, 1))
            self.assertEqual(reopened.image.stat().st_size, 8 * 16)
            self.assertEqual(reopened.read(0, root='newest'), NEWEST_BODY)
            self.assertFalse((Path(tmp) / 'volume.retention').exists())
            if event == 'after_retention_decision':
                self.assertEqual(reopened.read(2), BATCH2)
                self.assertEqual(reopened.read(3), BATCH3)
                self.assertEqual(reopened.read(4), BATCH4)
                with self.assertRaises(KeyError):
                    reopened.read(0, root='old-a')

    def test_exit_at_before_decision_restores_and_allows_retry(self):
        self._crash_and_check('before_retention_decision')

    def test_exit_at_after_decision_commits_full_batch(self):
        self._crash_and_check('after_retention_decision')


if __name__ == '__main__':
    unittest.main(verbosity=2)

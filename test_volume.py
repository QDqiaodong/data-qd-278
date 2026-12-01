import ast
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import GEOMETRY, fragmented
from volume import NoSpace, RetiredMedia, Volume


PROJECT = os.path.dirname(os.path.abspath(__file__))

FRAGMENTED_GEOMETRY = dict(blocks=6, block_size=32, slot_size=16, slots=14)


def U(seed):
    """Incompressible 32-byte body: occupies two 16-byte slots."""
    return bytes((seed + i) % 256 for i in range(32))


def C(value):
    """Compressible 32-byte body: occupies one slot."""
    return bytes((value,)) * 32


def build_fragmented(folder):
    """A 14-slot volume with free slots only at 0, 3, 6 and a pinned slot at 13.

    Final extents: A[1,3) B[4,6) C[7,8) D[8,10) E[10,12) F[12,13), a fixed
    one-slot reservation 'pin' at 13, and a 'cold' snapshot holding the old
    block 2 (extent C, cold-only) while sharing A, B, E and F with live.
    """
    volume = Volume(folder, **FRAGMENTED_GEOMETRY)
    volume.reserve('h0', 1, move_limit=0)
    volume.write(0, U(0))
    volume.reserve('h3', 1, move_limit=0)
    volume.write(1, U(32))
    volume.reserve('h6', 1, move_limit=0)
    volume.write(2, C(2))
    volume.reserve('h8', 2, move_limit=0)
    volume.write(3, U(64))
    volume.write(4, C(4))
    volume.reserve('pin', 1, move_limit=0)
    volume.snapshot('cold')
    for name in ('h0', 'h3', 'h6', 'h8'):
        volume.cancel_reservation(name)
    volume.write(2, U(96))
    return volume


FRAGMENTED_LAYOUT = ((1, 2), (4, 2), (7, 1), (8, 2), (10, 2), (12, 1))

CRASH_MOVE_SCRIPT = '''
import os, sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
folder, log = sys.argv[2], sys.argv[3]
volume = Volume(folder, blocks=6, block_size=32, slot_size=16, slots=14)
def fault(event, detail):
    with open(log, 'a') as handle:
        handle.write(repr((event, detail)) + '\\n')
    os._exit(0)
volume.reserve('batch', 3, move_limit=4, fault=fault)
with open(log, 'a') as handle:
    handle.write('returned\\n')
'''

CRASH_RESERVED_SCRIPT = '''
import os, sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
folder, log = sys.argv[2], sys.argv[3]
volume = Volume(folder, blocks=6, block_size=32, slot_size=16, slots=14)
def fault(event, detail):
    with open(log, 'a') as handle:
        handle.write(repr((event, detail)) + '\\n')
    os._exit(0)
volume.write_reserved('batch', [(2, bytes((7,)) * 32),
                                (5, bytes((128 + i) % 256 for i in range(32)))], fault=fault)
with open(log, 'a') as handle:
    handle.write('returned\\n')
'''


def run_script(script, folder, log):
    result = subprocess.run(
        [sys.executable, '-I', '-c', script, PROJECT, folder, log],
        capture_output=True, text=True)
    assert not result.stderr, result.stderr
    with open(log) as handle:
        return [ast.literal_eval(line) if line.startswith('(') else line
                for line in handle.read().splitlines()]


class VolumeTests(unittest.TestCase):
    def test_overwrite_after_snapshot_and_reopen(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, **GEOMETRY)
            volume.write(0, b'A' * 32)
            volume.snapshot('old')
            self.assertEqual(volume.layout(), ((0, 1),))
            volume.write(0, bytes(range(32)))
            reopened = Volume(tmp, **GEOMETRY)
            self.assertEqual(reopened.read(0, root='old'), b'A' * 32)
            self.assertEqual(reopened.read(0), bytes(range(32)))
            with self.assertRaises(NoSpace):
                reopened.write(1, bytes(range(32)))
            reopened.drop('old')
            self.assertEqual(reopened.layout(), ((1, 2),))
            self.assertEqual(reopened.image.stat().st_size, 64)
            with self.assertRaises(KeyError):
                reopened.read(0, root='old')

    def test_two_free_slots_can_be_unusable_when_nonadjacent(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, **dict(GEOMETRY, slots=5))
            fragmented(volume)
            self.assertEqual(volume.layout(), ((0, 1), (2, 1), (3, 1)))
            volume.snapshot('held')
            before = volume.image.read_bytes()
            with self.assertRaisesRegex(NoSpace, 'contiguous run of 2'):
                volume.write(3, bytes(range(32)))
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.read(1, root='held'), b'D' * 32)
            self.assertEqual(volume.read(3), bytes(32))


class ReservationTests(unittest.TestCase):
    def test_reserve_within_move_limit_and_overlapping_move(self):
        with TemporaryDirectory() as tmp:
            volume = build_fragmented(tmp)
            self.assertEqual(volume.layout(), FRAGMENTED_LAYOUT)
            self.assertEqual(volume.reservation('pin'), (13, 1))
            self.assertEqual(volume.read(2, root='cold'), C(2))
            self.assertEqual(volume.read(0, root='cold'), U(0))
            before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.reserve('batch', 3, move_limit=3)
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.layout(), FRAGMENTED_LAYOUT)
            self.assertEqual(volume.reservation('pin'), (13, 1))
            with self.assertRaises(KeyError):
                volume.reservation('batch')
            moves = []
            self.assertEqual(
                volume.reserve('batch', 3, move_limit=4,
                               fault=lambda event, detail: moves.append((event, detail))),
                (0, 3))
            self.assertEqual(volume.reservation('batch'), (0, 3))
            synced = [detail for event, detail in moves if event == 'after_move_sync']
            self.assertTrue(synced)
            self.assertTrue(any(src < dst + span and dst < src + span
                                for src, dst, span in synced),
                            f'no overlapping move in {synced}')
            for block, body in ((0, U(0)), (1, U(32)), (2, U(96)), (3, U(64)), (4, C(4))):
                self.assertEqual(volume.read(block), body)
            self.assertEqual(volume.read(2, root='cold'), C(2))
            self.assertEqual(volume.read(0, root='cold'), U(0))
            moves.clear()
            self.assertEqual(volume.reserve('batch', 3, move_limit=0,
                                            fault=lambda event, detail: moves.append(1)),
                             (0, 3))
            self.assertEqual(moves, [])
            with self.assertRaises(ValueError):
                volume.reserve('batch', 2, move_limit=0)

    def test_reservation_separates_free_slots(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=4, block_size=32, slot_size=16, slots=9)
            volume.write(0, C(0))
            volume.write(1, U(0))
            volume.write(2, U(32))
            volume.write(3, C(3))
            volume.snapshot('s')
            volume.write(0, C(9))
            volume.reserve('mid', 1, move_limit=0)
            volume.drop('s')
            self.assertEqual(volume.layout(), ((1, 2), (3, 2), (5, 1), (6, 1)))
            before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.reserve('x', 2, move_limit=9)
            self.assertEqual(volume.image.read_bytes(), before)
            with self.assertRaises(KeyError):
                volume.reservation('x')
            volume.cancel_reservation('mid')
            self.assertEqual(volume.reserve('x', 2, move_limit=0), (7, 2))

    def test_crash_during_defrag_move_recovers(self):
        with TemporaryDirectory() as tmp:
            opened = build_fragmented(tmp)
            log = os.path.join(tmp, 'faults.log')
            events = run_script(CRASH_MOVE_SCRIPT, tmp, log)
            self.assertNotIn('returned', events)
            synced = [detail for event, detail in events if event == 'after_move_sync']
            self.assertTrue(any(src < dst + span and dst < src + span
                                for src, dst, span in synced),
                            f'no overlapping move in {synced}')
            self.assertEqual(opened.read(2), U(96))
            self.assertEqual(opened.read(2, root='cold'), C(2))
            self.assertEqual(opened.read(0), U(0))
            reopened = Volume(tmp, **FRAGMENTED_GEOMETRY)
            for block, body in ((0, U(0)), (1, U(32)), (2, U(96)), (3, U(64)), (4, C(4))):
                self.assertEqual(reopened.read(block), body)
            self.assertEqual(reopened.read(2, root='cold'), C(2))
            self.assertEqual(reopened.read(0, root='cold'), U(0))
            self.assertEqual(reopened.reservation('pin'), (13, 1))
            with self.assertRaises(KeyError):
                reopened.reservation('batch')
            self.assertEqual(reopened.image.stat().st_size, 14 * 16)
            reloc = Path(tmp) / 'volume.reloc'
            self.assertFalse(reloc.exists() and reloc.stat().st_size > 32)
            self.assertEqual(reopened.reserve('batch', 3, move_limit=4), (0, 3))
            self.assertEqual(reopened.reservation('batch'), (0, 3))

    def test_write_reserved_commit_and_crash_retry(self):
        with TemporaryDirectory() as tmp:
            volume = build_fragmented(tmp)
            volume.reserve('batch', 3, move_limit=4)
            before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.write(5, C(5))
            self.assertEqual(volume.image.read_bytes(), before)
            log = os.path.join(tmp, 'faults.log')
            events = run_script(CRASH_RESERVED_SCRIPT, tmp, log)
            self.assertNotIn('returned', events)
            self.assertIn(('after_reserved_sync', (0, 3)), events)
            reopened = Volume(tmp, **FRAGMENTED_GEOMETRY)
            self.assertEqual(reopened.read(2), U(96))
            self.assertEqual(reopened.read(5), bytes(32))
            self.assertEqual(reopened.reservation('batch'), (0, 3))
            reopened.write_reserved('batch', [(2, C(7)), (5, U(128))])
            self.assertEqual(reopened.read(2), C(7))
            self.assertEqual(reopened.read(5), U(128))
            self.assertEqual(reopened.read(2, root='cold'), C(2))
            self.assertEqual(reopened.read(0, root='cold'), U(0))
            self.assertEqual(reopened.reservation('pin'), (13, 1))
            with self.assertRaises(KeyError):
                reopened.reservation('batch')
            self.assertEqual(reopened.reserve('batch', 1, move_limit=0), (8, 1))

    def test_recovery_survives_a_failing_operation(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=4, block_size=32, slot_size=16, slots=7)
            volume.write(0, C(0))
            volume.write(1, U(0))
            volume.write(2, C(2))
            volume.write(3, U(32))
            volume.write(1, C(1))
            volume.write(3, C(3))

            def bomb(event, detail):
                raise RuntimeError('simulated crash')

            with self.assertRaises(RuntimeError):
                volume.reserve('batch', 3, move_limit=3, fault=bomb)
            with self.assertRaises(KeyError):
                volume.reservation('batch')
            self.assertEqual(volume.read(1), C(1))
            self.assertEqual(volume.read(3), C(3))
            self.assertEqual(volume.read(0), C(0))
            self.assertEqual(volume.reserve('batch', 3, move_limit=3), (2, 3))
            self.assertEqual(volume.read(1), C(1))

    def test_reserve_validation(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, **GEOMETRY)
            for bad in ('', 'has space', 'slash/x', 'x' * 65, None, 3, '雪', 'bad!name'):
                with self.assertRaises(ValueError):
                    volume.reserve(bad, 1, move_limit=0)
            for bad_slots in (0, -1, 5, '1', None, True):
                with self.assertRaises(ValueError):
                    volume.reserve('ok', bad_slots, move_limit=0)
            for bad_limit in (-1, 5, '0', None, True):
                with self.assertRaises(ValueError):
                    volume.reserve('ok', 1, move_limit=bad_limit)
            self.assertEqual(volume.reserve('ok.name_1-x', 1, move_limit=0), (0, 1))
            self.assertEqual(volume.reserve('ok.name_1-x', 1, move_limit=0), (0, 1))
            with self.assertRaises(ValueError):
                volume.reserve('ok.name_1-x', 2, move_limit=0)
            with self.assertRaises(KeyError):
                volume.reservation('missing')
            with self.assertRaises(KeyError):
                volume.cancel_reservation('missing')
            with self.assertRaises(KeyError):
                volume.write_reserved('missing', [(0, bytes(32))])
            volume.cancel_reservation('ok.name_1-x')
            self.assertEqual(volume.reserve('ok.name_1-x', 2, move_limit=0), (0, 2))

    def test_reservation_count_limit(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=32, slot_size=16, slots=40)
            for index in range(32):
                self.assertEqual(volume.reserve(f'r{index}', 1, move_limit=0), (index, 1))
            with self.assertRaises(NoSpace):
                volume.reserve('one-too-many', 1, move_limit=0)
            volume.cancel_reservation('r5')
            self.assertEqual(volume.reserve('one-too-many', 1, move_limit=0), (5, 1))

    def test_write_reserved_validation(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, **GEOMETRY)
            volume.reserve('r', 2, move_limit=0)
            volume.reserve('r1', 1, move_limit=0)
            body = bytes(range(32))
            before = volume.image.read_bytes()
            for bad in ([], [(0, body)] * 9, [(0, body), (0, body)], [(4, body)],
                        [(0, b'short')], [(0, body), (1, body), (2, body)], 'nope'):
                with self.assertRaises(ValueError):
                    volume.write_reserved('r', bad)
            with self.assertRaises(ValueError):
                volume.write_reserved('r1', [(0, body)])
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.reservation('r'), (0, 2))
            self.assertEqual(volume.reservation('r1'), (2, 1))
            self.assertEqual(volume.read(0), bytes(32))

    def test_geometry_limits_for_new_entries(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=32, slot_size=1, slots=513)
            with self.assertRaises(ValueError):
                volume.reserve('r', 1, move_limit=0)
            with self.assertRaises(ValueError):
                volume.reservation('r')
            with self.assertRaises(ValueError):
                volume.cancel_reservation('r')
            with self.assertRaises(ValueError):
                volume.write_reserved('r', [(0, bytes(32))])
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=2 ** 21, slot_size=2 ** 21, slots=1)
            with self.assertRaises(ValueError):
                volume.reserve('r', 1, move_limit=0)


MEDIA_GEOMETRY = dict(blocks=16, block_size=32, slot_size=16, slots=21)


def media_body(seed):
    return bytes((seed * 7 + i) % 256 for i in range(32))


def build_media_fault(folder):
    """The 21-slot fault layout used by the media repair acceptance scenarios.

    Extents at 3, 5, 7 hold the same logical body (blocks 0, 1, 2 under both
    'live' and 'cold'); extent 9 holds another body (block 3). A three-slot
    reservation 'job' sits at (0, 3) and one-slot pins occupy 11, 15 and 18,
    leaving free runs (12,3), (16,2), (19,2). Bytes at extent 5 are then
    corrupted and slots 1, 3, 9 retired.
    """
    volume = Volume(folder, **MEDIA_GEOMETRY)
    body_a, body_b = media_body(10), media_body(99)
    volume.reserve('job', 3, move_limit=0)
    for index, seed in enumerate((10, 10, 10, 99)):
        name = f't{index}'
        volume.reserve(name, 2, move_limit=0)
        volume.write_reserved(name, [(index, media_body(seed))])
    volume.snapshot('cold')
    keep = {11: 'pin', 15: 'p15', 18: 'p18'}
    fillers = []
    for slot in range(11, 21):
        name = keep.get(slot, f'f{slot}')
        assert volume.reserve(name, 1, move_limit=0) == (slot, 1)
        if slot not in keep:
            fillers.append(name)
    for name in fillers:
        volume.cancel_reservation(name)
    with volume.image.open('r+b') as handle:
        handle.seek(5 * 16)
        handle.write(b'X' * 32)
    volume.retire_slots([1, 3, 9])
    return volume, body_a, body_b


CRASH_REBUILD_SCRIPT = '''
import os, sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
folder = sys.argv[2]
volume = Volume(folder, blocks=16, block_size=32, slot_size=16, slots=21)
body_b = bytes((99 * 7 + i) % 256 for i in range(32))
def fault(event):
    assert event == "after_rebuild_sync"
    os._exit(0)
volume.rebuild_media([3, 9], ["job"], replacements={9: body_b},
                     new_slot_limit=2, fault=fault)
raise SystemExit("fault callback did not exit")
'''


class MediaRetirementTests(unittest.TestCase):
    def test_retirement_isolates_slots_and_persists(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=7)
            volume.reserve('job', 3, move_limit=0)
            volume.reserve('walking', 2, move_limit=0)
            volume.retire_slots([1, 5])
            self.assertEqual(volume.retired_slots(), (1, 5))
            # Reporting the same slot again succeeds and changes nothing.
            volume.retire_slots((1,))
            self.assertEqual(volume.retired_slots(), (1, 5))
            before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.write(0, media_body(0))
            with self.assertRaises(NoSpace):
                volume.reserve('x', 2, move_limit=7)
            # A one-slot compressed block still cannot fulfill a touched reservation.
            with self.assertRaises(RetiredMedia):
                volume.write_reserved('job', [(0, bytes((7,)) * 32)])
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.reservation('job'), (0, 3))
            # Healthy reservation still fulfills; the last healthy slot reserves.
            volume.write_reserved('walking', [(1, media_body(3))])
            self.assertEqual(volume.read(1), media_body(3))
            self.assertEqual(volume.reserve('six', 1, move_limit=0), (6, 1))
            reopened = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=7)
            reopened.retire_slots([1])
            self.assertEqual(reopened.retired_slots(), (1, 5))
            self.assertEqual(reopened.read(1), media_body(3))

    def test_retirement_validation_and_limits(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=4, block_size=32, slot_size=16, slots=8)
            for bad in ([], (), 'nope', {1}, [1.0], [True], [-1], [8], [0, 0],
                        list(range(513))):
                with self.assertRaises(ValueError):
                    volume.retire_slots(bad)
            self.assertEqual(volume.retired_slots(), ())
            self.assertTrue(issubclass(RetiredMedia, IOError))
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=32, slot_size=1, slots=513)
            with self.assertRaises(ValueError):
                volume.retire_slots([1])
            with self.assertRaises(ValueError):
                volume.retired_slots()
            with self.assertRaises(ValueError):
                volume.rebuild_media([1], [], new_slot_limit=0)
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=2 ** 20 + 1,
                            slot_size=2 ** 20 + 1, slots=2)
            with self.assertRaises(ValueError):
                volume.retire_slots([0])

    def test_retired_extent_reads_fail_through_every_root_but_live_can_remap(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=4, block_size=32, slot_size=16, slots=12)
            volume.write(0, media_body(1))
            volume.snapshot('snap')
            volume.write(0, media_body(2))
            volume.retire_slots([0])
            # The snapshot extent has healthy bytes but one retired slot.
            with self.assertRaises(RetiredMedia):
                volume.read(0, root='snap')
            self.assertEqual(volume.read(0), media_body(2))
            volume.write(0, media_body(3))
            self.assertEqual(volume.read(0), media_body(3))
            with self.assertRaises(RetiredMedia):
                volume.read(0, root='snap')
            # Hole reads and the mapping/snapshot records are untouched.
            self.assertEqual(volume.read(3), bytes(32))
            volume.drop('snap')
            with self.assertRaises(KeyError):
                volume.read(0, root='snap')
            self.assertEqual(volume.retired_slots(), (0,))

    def test_defrag_treats_retired_slots_and_damaged_extents_as_barriers(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=10)
            volume.write(0, bytes((0,)) * 32)
            volume.write(1, media_body(1))
            volume.reserve('r', 2, move_limit=0)
            volume.write(2, media_body(2))
            volume.retire_slots([8, 3])
            self.assertEqual(volume.reserve('r', 2, move_limit=0), (3, 2))
            with self.assertRaises(RetiredMedia):
                volume.write_reserved('r', [(3, bytes((3,)) * 32)])
            volume.cancel_reservation('r')
            gap, width = volume.reserve('x', 2, move_limit=10)
            self.assertEqual(width, 2)
            self.assertFalse({3, 8} & set(range(gap, gap + width)))
            self.assertEqual(volume.read(2), media_body(2))
            self.assertEqual(volume.retired_slots(), (3, 8))

    def test_rebuild_planning_budgets_and_trusted_sources(self):
        with TemporaryDirectory() as tmp:
            volume, body_a, body_b = build_media_fault(tmp)
            for root in ('live', 'cold'):
                for block in (0, 3):
                    with self.assertRaises(RetiredMedia):
                        volume.read(block, root=root)
                with self.assertRaises(IOError):
                    volume.read(1, root=root)
                self.assertEqual(volume.read(2, root=root), body_a)
            before = volume.image.read_bytes()
            with self.assertRaises(NoSpace):
                volume.rebuild_media([3, 9], ['job'],
                                     replacements={9: body_b}, new_slot_limit=1)
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.reservation('job'), (0, 3))
            with self.assertRaises(RetiredMedia):
                volume.write_reserved('job', [(0, bytes((1,)) * 32)])
            volume.rebuild_media([3, 9], ['job'],
                                 replacements={9: body_b}, new_slot_limit=2)
            self.assertEqual(volume.reservation('job'), (12, 3))
            # Extent 3 shares the verified copy at 7; only extent 9 is written
            # fresh into the lowest healthy two-slot run.
            self.assertEqual(volume.layout(), ((5, 2), (7, 2), (16, 2)))
            for root in ('live', 'cold'):
                self.assertEqual(volume.read(0, root=root), body_a)
                self.assertEqual(volume.read(2, root=root), body_a)
                self.assertEqual(volume.read(3, root=root), body_b)
            self.assertEqual(volume.retired_slots(), (1, 3, 9))

        with TemporaryDirectory() as tmp:
            volume, body_a, body_b = build_media_fault(tmp)
            volume.rebuild_media([3, 9], ['job'],
                                 replacements={9: body_b}, new_slot_limit=4)
            self.assertEqual(volume.reservation('job'), (12, 3))
            for root in ('live', 'cold'):
                self.assertEqual(volume.read(0, root=root), body_a)
                self.assertEqual(volume.read(3, root=root), body_b)

        with TemporaryDirectory() as tmp:
            volume, _, body_b = build_media_fault(tmp)
            with volume.image.open('r+b') as handle:
                handle.seek(7 * 16)
                handle.write(b'Y' * 32)
            before = volume.image.read_bytes()
            with self.assertRaises(RetiredMedia):
                volume.rebuild_media([3, 9], ['job'],
                                     replacements={9: body_b}, new_slot_limit=4)
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.reservation('job'), (0, 3))
            self.assertEqual(volume.layout(), ((3, 2), (5, 2), (7, 2), (9, 2)))

    def test_rebuild_validation(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=20)
            volume.write(0, media_body(5))
            volume.reserve('res', 2, move_limit=0)
            volume.retire_slots([0, 2])
            body = media_body(5)
            calls = (
                dict(extents=[9], reservations=[], new_slot_limit=0),
                dict(extents=[4], reservations=[], new_slot_limit=0),
                dict(extents=[0, 0], reservations=[], new_slot_limit=0),
                dict(extents=[0] * 9, reservations=[], new_slot_limit=0),
                dict(extents=[], reservations=['missing'], new_slot_limit=0),
                dict(extents=[], reservations=['res', 'res'], new_slot_limit=0),
                dict(extents=[], reservations=['res'] * 5, new_slot_limit=0),
                dict(extents=[], reservations=[], new_slot_limit=0),
                dict(extents=[0], reservations=[], replacements={5: body},
                     new_slot_limit=0),
                dict(extents=[0], reservations=[], replacements={0: b'short'},
                     new_slot_limit=0),
                dict(extents=[0], reservations=[],
                     replacements={0: media_body(6)}, new_slot_limit=0),
                dict(extents=[0], reservations=[], new_slot_limit=-1),
                dict(extents=[0], reservations=[], new_slot_limit=21),
                dict(extents=[0], reservations=[], new_slot_limit='0'),
            )
            for kwargs in calls:
                with self.assertRaises(ValueError):
                    volume.rebuild_media(**kwargs)
            volume.reserve('healthy', 1, move_limit=0)
            with self.assertRaises(ValueError):
                volume.rebuild_media([], ['healthy'], new_slot_limit=0)
            # Retired records survive failed rebuilds and reservation removal.
            self.assertEqual(volume.retired_slots(), (0, 2))
            volume.cancel_reservation('res')
            self.assertEqual(volume.retired_slots(), (0, 2))

    def test_rebuild_shares_verified_copies_and_recovers_from_fault(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=20)
            volume.write(0, media_body(7))
            volume.write(1, media_body(7))
            volume.write(2, media_body(8))
            volume.retire_slots([0, 4])
            volume.rebuild_media([0, 4], [],
                                 replacements={4: media_body(8)}, new_slot_limit=2)
            self.assertEqual(volume.read(0), media_body(7))
            self.assertEqual(volume.read(1), media_body(7))
            self.assertEqual(volume.read(2), media_body(8))
            self.assertEqual(volume.layout(), ((2, 2), (6, 2)))
            volume.retire_slots([2, 6])
            before = volume.image.read_bytes()
            with self.assertRaises(RetiredMedia):
                volume.rebuild_media([2], [], new_slot_limit=2)
            self.assertEqual(volume.image.read_bytes(), before)

        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=16)
            volume.write(0, media_body(9))
            volume.write(1, media_body(9))
            volume.reserve('res', 2, move_limit=0)
            volume.retire_slots([0, 4])

            def bomb(event):
                raise RuntimeError('boom')

            with self.assertRaises(RuntimeError):
                volume.rebuild_media([0], ['res'], fault=bomb, new_slot_limit=2)
            self.assertEqual(volume.reservation('res'), (4, 2))
            with self.assertRaises(RetiredMedia):
                volume.read(0)
            volume.rebuild_media([0], ['res'], new_slot_limit=2)
            self.assertEqual(volume.read(0), media_body(9))
            self.assertNotEqual(volume.reservation('res'), (4, 2))
            self.assertEqual(volume.retired_slots(), (0, 4))

    def test_rebuild_crash_at_sync_point_retries_cleanly(self):
        with TemporaryDirectory() as tmp:
            opened, body_a, body_b = build_media_fault(tmp)
            image_before = opened.image.read_bytes()
            result = subprocess.run(
                [sys.executable, '-I', '-c', CRASH_REBUILD_SCRIPT, PROJECT, tmp],
                capture_output=True, text=True)
            self.assertEqual(result.stderr, '', result.stderr)
            self.assertEqual(result.returncode, 0)
            # The already-open instance still enforces every isolation rule.
            for root in ('live', 'cold'):
                for block in (0, 3):
                    with self.assertRaises(RetiredMedia):
                        opened.read(block, root=root)
            self.assertEqual(opened.reservation('job'), (0, 3))
            with self.assertRaises(RetiredMedia):
                opened.write_reserved('job', [(4, bytes(32))])
            reopened = Volume(tmp, **MEDIA_GEOMETRY)
            self.assertEqual(reopened.retired_slots(), (1, 3, 9))
            self.assertEqual(reopened.reservation('job'), (0, 3))
            for slot in (1, 3, 9):
                start, end = slot * 16, (slot + 1) * 16
                self.assertEqual(image_before[start:end],
                                 reopened.image.read_bytes()[start:end])
            reopened.rebuild_media([3, 9], ['job'],
                                   replacements={9: body_b}, new_slot_limit=2)
            self.assertEqual(reopened.reservation('job'), (12, 3))
            self.assertEqual(reopened.reservation('pin'), (11, 1))
            for root in ('live', 'cold'):
                self.assertEqual(reopened.read(0, root=root), body_a)
                self.assertEqual(reopened.read(2, root=root), body_a)
                self.assertEqual(reopened.read(3, root=root), body_b)
            image_final = reopened.image.read_bytes()
            for slot in (1, 3, 9):
                start, end = slot * 16, (slot + 1) * 16
                self.assertEqual(image_before[start:end], image_final[start:end])
            # Overwrite the logical blocks on the shared candidate, drop cold,
            # and confirm the rebuilt live data remains readable.
            reopened.write_reserved('job', [(0, b'Q' * 32), (2, b'R' * 32)])
            reopened.drop('cold')
            self.assertEqual(reopened.read(0), b'Q' * 32)
            self.assertEqual(reopened.read(2), b'R' * 32)
            self.assertEqual(reopened.read(3), body_b)


if __name__ == '__main__':
    unittest.main()

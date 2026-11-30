import ast
import os
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import GEOMETRY, fragmented
from volume import NoSpace, Volume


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


if __name__ == '__main__':
    unittest.main()

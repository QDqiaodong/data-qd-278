"""Tests for revocable single-segment fault protection of read-only snapshots."""

import hashlib
import os
import subprocess
import sys
import unittest
from tempfile import TemporaryDirectory

from volume import NoSpace, RetiredMedia, Volume
from test_volume import C, U, build_fragmented

PROJECT = os.path.dirname(os.path.abspath(__file__))

PROTECT_GEOMETRY = dict(blocks=8, block_size=32, slot_size=16, slots=12)

CHECKPOINT_A = hashlib.sha256(b'checkpoint/A').digest()
CHECKPOINT_B = hashlib.sha256(b'checkpoint/B').digest()


def build_acceptance_layout(folder, *, protect=False, extra_slot_limit=2, fault=None):
    """The exact 12-slot acceptance arrangement from the task.

    Slots: checkpoint/ordinary block 0 = A digest at [0,2), block 1 = B
    digest at [2,4); witness block 2 = A at [4,2), block 3 = B at [6,2);
    live block 2 = b'w'*32 at [8,1), live block 3 = b'x'*32 at [9,1);
    the witness B copy at [6,2) is then byte-corrupted. Healthy free run is
    only [10,12). A has a verified outside copy at [4,2); B has none.
    """
    volume = Volume(folder, **PROTECT_GEOMETRY)
    volume.write(0, CHECKPOINT_A)
    volume.write(1, CHECKPOINT_B)
    volume.snapshot('checkpoint')
    volume.snapshot('ordinary')
    volume.write(2, CHECKPOINT_A)
    volume.write(3, CHECKPOINT_B)
    volume.snapshot('witness')
    volume.write(2, b'w' * 32)
    volume.write(3, b'x' * 32)
    with volume.image.open('r+b') as handle:
        handle.seek(6 * 16)
        handle.write(b'Z' * 32)
    if protect:
        volume.protect_snapshot('checkpoint', [0, 1],
                                extra_slot_limit=extra_slot_limit, fault=fault)
    return volume


CRASH_PROTECT_SCRIPT = '''
import os, sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
folder = sys.argv[2]
volume = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=12)
def fault(event):
    assert event == "before_protection_publish", repr(event)
    os._exit(0)
volume.protect_snapshot("checkpoint", [0, 1], extra_slot_limit=2, fault=fault)
raise SystemExit("fault callback did not exit")
'''


def run_crash_script(folder):
    result = subprocess.run(
        [sys.executable, '-I', '-c', CRASH_PROTECT_SCRIPT, PROJECT, folder],
        capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return result


class ProtectEstablishmentTests(unittest.TestCase):
    def test_acceptance_budget_zero_refuses_and_budget_two_succeeds(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp)
            before_image = volume.image.read_bytes()
            before_layout = volume.layout()
            self.assertEqual(before_layout,
                             ((0, 2), (2, 2), (4, 2), (6, 2), (8, 1), (9, 1)))
            with self.assertRaises(NoSpace):
                volume.protect_snapshot('checkpoint', [0, 1], extra_slot_limit=0)
            self.assertEqual(volume.image.read_bytes(), before_image)
            self.assertEqual(volume.layout(), before_layout)
            self.assertEqual(volume.snapshot_protection('checkpoint'), ())

            result = volume.protect_snapshot(
                'checkpoint', (1, 0), extra_slot_limit=2)  # tuple + unsorted input
            self.assertEqual(result, (0, 1))
            self.assertEqual(volume.snapshot_protection('checkpoint'), (0, 1))
            layout = volume.layout()
            self.assertEqual(layout,
                             ((0, 2), (2, 2), (4, 2), (6, 2), (8, 1), (9, 1), (10, 2)))
            # The two newly occupied slots hold the original B bytes.
            image = volume.image.read_bytes()
            self.assertEqual(image[10 * 16:12 * 16], CHECKPOINT_B)
            self.assertEqual(volume.image.stat().st_size, 12 * 16)
            # The reused A material is the verified witness extent at [4,2);
            # no extra slots were spent on A.
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)

    def test_idempotent_same_set_and_different_set_value_error(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            self.assertEqual(
                volume.protect_snapshot('checkpoint', [1, 0], extra_slot_limit=2),
                (0, 1))
            with self.assertRaises(ValueError):
                volume.protect_snapshot('checkpoint', [0], extra_slot_limit=2)
            with self.assertRaises(ValueError):
                volume.protect_snapshot('checkpoint', [0, 1, 2], extra_slot_limit=2)
            # Unprotect then re-register with a different set.
            self.assertEqual(volume.unprotect_snapshot('checkpoint'), (0, 1))
            self.assertEqual(volume.protect_snapshot(
                'checkpoint', [0], extra_slot_limit=0), (0,))
            self.assertEqual(volume.snapshot_protection('checkpoint'), (0,))

    def test_validation_identity_and_geometry(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=12)
            volume.write(0, CHECKPOINT_A)
            volume.snapshot('snap')
            volume.fork('branch', base='snap')
            bad_calls = [
                dict(name='live', blocks=[0], extra_slot_limit=0),
                dict(name='', blocks=[0], extra_slot_limit=0),
                dict(name='bad name', blocks=[0], extra_slot_limit=0),
                dict(name='#base#snap', blocks=[0], extra_slot_limit=0),
                dict(name='branch', blocks=[0], extra_slot_limit=0),
                dict(name='snap', blocks=[], extra_slot_limit=0),
                dict(name='snap', blocks=[0, 1, 2, 3, 4, 5, 6, 7, 8],
                     extra_slot_limit=0),
                dict(name='snap', blocks=[0, 0], extra_slot_limit=0),
                dict(name='snap', blocks=[-1], extra_slot_limit=0),
                dict(name='snap', blocks=[8], extra_slot_limit=0),
                dict(name='snap', blocks=[True], extra_slot_limit=0),
                dict(name='snap', blocks=(1.0,), extra_slot_limit=0),
                dict(name='snap', blocks='01', extra_slot_limit=0),
                dict(name='snap', blocks={0}, extra_slot_limit=0),
                dict(name='snap', blocks=[0], extra_slot_limit=-1),
                dict(name='snap', blocks=[0], extra_slot_limit=13),
                dict(name='snap', blocks=[0], extra_slot_limit='2'),
                dict(name='snap', blocks=[0], extra_slot_limit=True),
            ]
            for kwargs in bad_calls:
                with self.subTest(kwargs=kwargs):
                    with self.assertRaises(ValueError):
                        volume.protect_snapshot(**kwargs)
            with self.assertRaises(KeyError):
                volume.protect_snapshot('missing', [0], extra_slot_limit=0)
            with self.assertRaises(KeyError):
                volume.snapshot_protection('missing')
            with self.assertRaises(ValueError):
                volume.snapshot_protection('live')
            with self.assertRaises(ValueError):
                volume.unprotect_snapshot('branch')
            # Query/unprotect on an unprotected existing snapshot are clean.
            self.assertEqual(volume.snapshot_protection('snap'), ())
            self.assertEqual(volume.unprotect_snapshot('snap'), ())

        with TemporaryDirectory() as tmp:
            big = Volume(tmp, blocks=4097, block_size=32, slot_size=16, slots=12)
            with self.assertRaises(ValueError):
                big.protect_snapshot('s', [0], extra_slot_limit=0)
        with TemporaryDirectory() as tmp:
            big = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=513)
            with self.assertRaises(ValueError):
                big.snapshot_protection('s')
            with self.assertRaises(ValueError):
                big.unprotect_snapshot('s')
        with TemporaryDirectory() as tmp:
            big = Volume(tmp, blocks=8, block_size=2 ** 20 + 1,
                         slot_size=2 ** 20 + 1, slots=1)
            with self.assertRaises(ValueError):
                big.protect_snapshot('s', [0], extra_slot_limit=0)

    def test_protection_quota_is_four_snapshots(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=12)
            volume.write(0, CHECKPOINT_A)
            for name in ('s1', 's2', 's3', 's4', 's5'):
                volume.snapshot(name)
            # Hole blocks need no material or slots; four protections register.
            for index, name in enumerate(('s1', 's2', 's3', 's4'), start=1):
                self.assertEqual(
                    volume.protect_snapshot(name, [index], extra_slot_limit=0),
                    (index,))
            with self.assertRaises(NoSpace):
                volume.protect_snapshot('s5', [5], extra_slot_limit=0)
            self.assertEqual(volume.snapshot_protection('s5'), ())
            # Releasing one slot in the quota lets the fifth register.
            volume.unprotect_snapshot('s1')
            self.assertEqual(volume.protect_snapshot('s5', [5], extra_slot_limit=0), (5,))
            self.assertEqual(
                [volume.snapshot_protection(n) for n in ('s2', 's3', 's4', 's5')],
                [(2,), (3,), (4,), (5,)])

    def test_establishment_reads_originals_and_refuses_damaged_original(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp)
            # Retire the checkpoint A original before protecting.
            volume.retire_slots([0])
            before = volume.image.read_bytes()
            with self.assertRaises(RetiredMedia):
                volume.protect_snapshot('checkpoint', [0, 1], extra_slot_limit=2)
            self.assertEqual(volume.image.read_bytes(), before)
            self.assertEqual(volume.snapshot_protection('checkpoint'), ())
            self.assertEqual(volume.layout(),
                             ((0, 2), (2, 2), (4, 2), (6, 2), (8, 1), (9, 1)))

    def test_hole_blocks_register_without_occupancy(self):
        with TemporaryDirectory() as tmp:
            # A selection consisting only of holes needs no material or slots.
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=8)
            volume.write(0, CHECKPOINT_A)
            volume.snapshot('cp')
            result = volume.protect_snapshot('cp', [3, 7], extra_slot_limit=0)
            self.assertEqual(result, (3, 7))
            self.assertEqual(volume.read(3, root='cp'), bytes(32))
            self.assertEqual(volume.read(7, root='cp'), bytes(32))
            self.assertEqual(volume.layout(), ((0, 2),))

        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=12)
            volume.write(0, CHECKPOINT_A)
            volume.snapshot('cp')
            # A second root holds a verified outside copy of block 0 content.
            volume.write(2, CHECKPOINT_A)
            volume.snapshot('witness')
            result = volume.protect_snapshot('cp', [0, 3, 7], extra_slot_limit=0)
            self.assertEqual(result, (0, 3, 7))
            self.assertEqual(volume.read(3, root='cp'), bytes(32))
            self.assertEqual(volume.read(7, root='cp'), bytes(32))
            # Block 0 reuses the outside extent at [2,2); no new slots.
            self.assertEqual(volume.layout(), ((0, 2), (2, 2)))
            self.assertEqual(volume.snapshot_protection('cp'), (0, 3, 7))


class ProtectFaultReadTests(unittest.TestCase):
    def test_retire_a_original_slot_checkpoint_recovers_others_fail(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            volume.retire_slots([0])  # one slot of A original [0,2)
            before_layout = volume.layout()
            before_image = volume.image.read_bytes()
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            # Recovery reads are pure: no image or layout writes.
            self.assertEqual(volume.layout(), before_layout)
            self.assertEqual(volume.image.read_bytes(), before_image)
            for root in ('live', 'ordinary'):
                with self.assertRaises(RetiredMedia):
                    volume.read(0, root=root)
            # Retiring the A recovery material [4,2) too removes the fallback.
            volume.retire_slots([4, 5])
            with self.assertRaises(RetiredMedia):
                volume.read(0, root='checkpoint')
            # The unprotected block 1 of checkpoint still follows old rules:
            # its original is healthy here.
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)

    def test_corrupt_b_original_body_checkpoint_recovers_others_fail(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            with volume.image.open('r+b') as handle:
                handle.seek(2 * 16)  # B original extent [2,4)
                handle.write(b'Q' * 32)
            before_layout = volume.layout()
            before_image = volume.image.read_bytes()
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)
            self.assertEqual(volume.layout(), before_layout)
            self.assertEqual(volume.image.read_bytes(), before_image)
            for root in ('live', 'ordinary'):
                with self.assertRaises(IOError):
                    volume.read(1, root=root)
            # Retire one slot of the B redundancy at [10,2): no trusted copy.
            volume.retire_slots([10])
            with self.assertRaises(IOError):
                volume.read(1, root='checkpoint')

    def test_healthy_original_still_served_when_redundancy_retired(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            volume.retire_slots([10, 11])  # B redundancy segment gone
            volume.retire_slots([4])       # A reused material segment damaged
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)
            # Normal reads through the other roots are unaffected too.
            self.assertEqual(volume.read(0, root='ordinary'), CHECKPOINT_A)
            self.assertEqual(volume.read(1, root='ordinary'), CHECKPOINT_B)

    def test_multiple_segment_damage_still_recovers_when_materials_trusted(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            # Damage A original AND the witness A copy that protection reused?
            # Protection's A material is [4,2); if both original [0,2) and the
            # fresh B copy... simulate two faults but keep one A material path:
            volume.retire_slots([0])        # A original lost
            volume.retire_slots([10])      # one slot of B redundancy
            # A recovers from [4,2); B's original [2,4) is still healthy.
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)

    def test_unprotected_blocks_keep_original_errors(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp)
            # Protect only block 0; checkpoint's block 1 stays unprotected.
            self.assertEqual(
                volume.protect_snapshot('checkpoint', [0], extra_slot_limit=2), (0,))
            volume.retire_slots([0])
            # The protected block recovers from its held material.
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            # Checkpoint block 1 is mapped (B at [2,4)) but not in the protected
            # set; its healthy original serves through the ordinary path.
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)
            # An unprotected snapshot sharing the bad A extent fails as before.
            with self.assertRaises(RetiredMedia):
                volume.read(0, root='ordinary')
            # A hole of the protected snapshot still reads zero.
            self.assertEqual(volume.read(5, root='checkpoint'), bytes(32))


class ProtectReleaseAndLifecycleTests(unittest.TestCase):
    def test_drop_witness_releases_corrupt_copy_and_write_reuses_it(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            volume.drop('witness')
            # The protection still holds A's reused segment [4,2); the corrupted
            # witness-only B segment [6,2) is free again.
            self.assertEqual(
                volume.layout(),
                ((0, 2), (2, 2), (4, 2), (8, 1), (9, 1), (10, 2)))
            new_body = bytes((i * 3 + 1) % 256 for i in range(32))
            volume.write(4, new_body)  # incompressible -> two slots at [6,8)
            self.assertEqual(volume.layout(),
                             ((0, 2), (2, 2), (4, 2), (6, 2), (8, 1), (9, 1), (10, 2)))
            self.assertEqual(volume.image.stat().st_size, 192)
            self.assertEqual(volume.read(4), new_body)
            # Protection of checkpoint remains functional.
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)

    def test_unprotect_releases_capacity_and_restores_original_errors(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            volume.retire_slots([0])
            self.assertEqual(volume.read(0, root='checkpoint'), CHECKPOINT_A)
            self.assertEqual(volume.unprotect_snapshot('checkpoint'), (0, 1))
            self.assertEqual(volume.snapshot_protection('checkpoint'), ())
            # The fresh B segment [10,2) is released; move_limit=0 reserve takes it.
            self.assertEqual(volume.reserve('cap', 2, move_limit=0), (10, 2))
            with self.assertRaises(RetiredMedia):
                volume.read(0, root='checkpoint')
            # Reserve can be cancelled and the name reused.
            volume.cancel_reservation('cap')
            self.assertEqual(volume.unprotect_snapshot('checkpoint'), ())

    def test_drop_protected_snapshot_then_recreate_starts_unprotected(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            volume.drop('checkpoint')
            with self.assertRaises(KeyError):
                volume.snapshot_protection('checkpoint')
            # The protection occupancy is gone with the registration.
            self.assertNotIn((10, 2), volume.layout())
            volume.write(5, bytes(32))
            volume.snapshot('checkpoint')
            self.assertEqual(volume.snapshot_protection('checkpoint'), ())
            # Protecting the recreated name works from scratch; block 6 is a
            # hole in the recreated snapshot and needs no slots.
            result = volume.protect_snapshot('checkpoint', [6], extra_slot_limit=0)
            self.assertEqual(result, (6,))

    def test_protection_persists_across_reopen(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            reopened = Volume(tmp, **PROTECT_GEOMETRY)
            self.assertEqual(reopened.snapshot_protection('checkpoint'), (0, 1))
            self.assertEqual(reopened.layout(),
                             ((0, 2), (2, 2), (4, 2), (6, 2), (8, 1), (9, 1), (10, 2)))
            reopened.retire_slots([2])
            self.assertEqual(reopened.read(1, root='checkpoint'), CHECKPOINT_B)
            reopened.retire_slots([0])
            self.assertEqual(reopened.read(0, root='checkpoint'), CHECKPOINT_A)
            # Unprotect on the reopened instance persists too.
            reopened.unprotect_snapshot('checkpoint')
            again = Volume(tmp, **PROTECT_GEOMETRY)
            self.assertEqual(again.snapshot_protection('checkpoint'), ())

    def test_cross_protection_material_sharing_and_release_refcount(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=16)
            body = bytes((i * 13 + 2) % 256 for i in range(32))
            volume.write(0, body)  # [0,2)
            volume.snapshot('cp1')
            volume.snapshot('cp2')
            # cp1 pays for a fresh independent copy at [2,2).
            self.assertEqual(
                volume.protect_snapshot('cp1', [0], extra_slot_limit=2), (0,))
            self.assertEqual(volume.layout(), ((0, 2), (2, 2)))
            # cp2's only outside verified copy is cp1's held material; budget 0
            # must still succeed by sharing the segment.
            self.assertEqual(
                volume.protect_snapshot('cp2', [0], extra_slot_limit=0), (0,))
            self.assertEqual(volume.layout(), ((0, 2), (2, 2)))
            # Releasing cp1 keeps the shared material because cp2 references it.
            volume.unprotect_snapshot('cp1')
            self.assertIn((2, 2), volume.layout())
            self.assertEqual(volume.read(0, root='cp2'), body)
            # Releasing cp2 frees it.
            volume.unprotect_snapshot('cp2')
            self.assertEqual(volume.layout(), ((0, 2),))

    def test_defrag_treats_protection_material_as_fixed_boundary(self):
        with TemporaryDirectory() as tmp:
            # The established 14-slot fragmented layout: free singles at 0, 3, 6
            # and a one-slot 'pin' reservation at 13; snapshot 'cold' holds
            # the compressible block 2 extent C(2) at slot 7.
            volume = build_fragmented(tmp)
            self.assertEqual(volume.layout(),
                             ((1, 2), (4, 2), (7, 1), (8, 2), (10, 2), (12, 1)))
            # Protect cold block 2. Its C(2) content has no outside copy, so
            # protection writes a fresh one-slot copy into the lowest free run
            # at slot 0 (extra_slot_limit=1). That segment is pinned.
            self.assertEqual(
                volume.protect_snapshot('cold', [2], extra_slot_limit=1), (2,))
            self.assertEqual(
                volume.layout(),
                ((0, 1), (1, 2), (4, 2), (7, 1), (8, 2), (10, 2), (12, 1)))
            # The old cheap reserve opening (0,3) in the unprotected layout
            # would have moved extent (1,2) across the pinned material at 0;
            # pinning makes that plan impossible without crossing protection.
            with self.assertRaises(NoSpace):
                volume.reserve('batch', 3, move_limit=4)
            # A one-slot reserve still takes the next healthy free run at slot 3.
            self.assertEqual(volume.reserve('one', 1, move_limit=0), (3, 1))
            volume.cancel_reservation('one')
            # Retire the cold original at slot 7; recovery must read the pinned
            # protection material at slot 0 and return C(2).
            volume.retire_slots([7])
            self.assertEqual(volume.read(2, root='cold'), C(2))
            # The pinned material segment is still in the layout and healthy.
            self.assertIn((0, 1), volume.layout())
            # Other cold blocks keep their ordinary reads.
            self.assertEqual(volume.read(0, root='cold'), U(0))


class ProtectCrashTests(unittest.TestCase):
    def test_exit_at_before_protection_publish_then_retry_across_reopen(self):
        with TemporaryDirectory() as tmp:
            opened = build_acceptance_layout(tmp)
            pre_layout = opened.layout()
            run_crash_script(tmp)
            # The pre-existing instance sees no registration and no leaked use.
            self.assertEqual(opened.snapshot_protection('checkpoint'), ())
            self.assertEqual(opened.layout(), pre_layout)
            self.assertEqual(opened.read(0, root='checkpoint'), CHECKPOINT_A)
            self.assertEqual(opened.read(1, root='checkpoint'), CHECKPOINT_B)
            # Durable orphan bytes in the planned slots are allowed to remain.
            self.assertEqual(
                opened.image.read_bytes()[10 * 16:12 * 16], CHECKPOINT_B)
            reopened = Volume(tmp, **PROTECT_GEOMETRY)
            self.assertEqual(reopened.snapshot_protection('checkpoint'), ())
            self.assertEqual(reopened.layout(), pre_layout)
            # Same request retried from the open instance registers durably.
            self.assertEqual(
                opened.protect_snapshot('checkpoint', [0, 1], extra_slot_limit=2),
                (0, 1))
            cross = Volume(tmp, **PROTECT_GEOMETRY)
            self.assertEqual(cross.snapshot_protection('checkpoint'), (0, 1))
            cross.retire_slots([2])
            self.assertEqual(cross.read(1, root='checkpoint'), CHECKPOINT_B)
            cross.retire_slots([0])
            self.assertEqual(cross.read(0, root='checkpoint'), CHECKPOINT_A)

    def test_fault_exception_before_commit_leaves_no_registration(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp)

            def bomb(event):
                raise RuntimeError('stop before publish')

            with self.assertRaises(RuntimeError):
                volume.protect_snapshot('checkpoint', [0, 1],
                                        extra_slot_limit=2, fault=bomb)
            self.assertEqual(volume.snapshot_protection('checkpoint'), ())
            self.assertEqual(volume.layout(),
                             ((0, 2), (2, 2), (4, 2), (6, 2), (8, 1), (9, 1)))
            # Retry without a fault succeeds.
            self.assertEqual(
                volume.protect_snapshot('checkpoint', [0, 1], extra_slot_limit=2),
                (0, 1))


class ProtectRebuildInteractionTests(unittest.TestCase):
    def test_rebuild_shares_origin_then_two_protected_blocks_share_segment(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=8, block_size=32, slot_size=16, slots=12)
            shared_body = bytes((i * 11 + 5) % 256 for i in range(32))
            volume.write(0, shared_body)  # [0,2)
            volume.write(1, shared_body)  # [2,2), identical content
            volume.snapshot('cp')
            self.assertEqual(
                volume.protect_snapshot('cp', [0, 1], extra_slot_limit=2), (0, 1))
            self.assertEqual(volume.layout(), ((0, 2), (2, 2), (4, 2)))
            # Rebuild the damaged first extent onto the verified copy at [2,2):
            # both protected blocks of 'cp' now reference one original segment.
            volume.retire_slots([0])
            volume.rebuild_media([0], [], new_slot_limit=0)
            self.assertEqual(volume.layout(), ((2, 2), (4, 2)))
            # One slot of the shared original segment fails; both blocks recover
            # from the protection's independent material at [4,2).
            volume.retire_slots([2])
            self.assertEqual(volume.read(0, root='cp'), shared_body)
            self.assertEqual(volume.read(1, root='cp'), shared_body)
            # The unprotected live root references the same damaged segment.
            with self.assertRaises(RetiredMedia):
                volume.read(0)

    def test_rebuild_counts_protection_occupancy_in_budget(self):
        with TemporaryDirectory() as tmp:
            volume = build_acceptance_layout(tmp, protect=True)
            # Retire the corrupted-witness extent? It is not retired. Retire the
            # witness B extent [6,2) by retiring one of its slots, then rebuild
            # it with an external replacement: protection occupancy [10,2) and
            # the reused [4,2) must block placement, but the free [6,2) region
            # itself is the selected extent and repair shares/writes elsewhere.
            volume.retire_slots([6])
            body_b = CHECKPOINT_B
            # Extent start 6 holds the corrupted witness B bytes but its stored
            # digest is still CHECKPOINT_B's digest; an external replacement is
            # accepted only against that stored digest.
            volume.rebuild_media([6], [], replacements={6: body_b},
                                 new_slot_limit=2)
            self.assertEqual(volume.read(3, root='witness'), CHECKPOINT_B)
            # Protection still serves checkpoint B from [10,2).
            self.assertEqual(volume.read(1, root='checkpoint'), CHECKPOINT_B)


if __name__ == '__main__':
    unittest.main(verbosity=2)

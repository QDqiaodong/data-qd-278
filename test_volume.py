import unittest
from tempfile import TemporaryDirectory

from demo import GEOMETRY, fragmented
from volume import NoSpace, Volume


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

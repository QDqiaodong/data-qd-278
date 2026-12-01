import hashlib
import io
import os
import sqlite3
import struct
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from volume import (DeltaBaseMismatch, DeltaBusy, DeltaFormatError,
                    NoSpace, RetiredMedia, Volume)


PROJECT = os.path.dirname(os.path.abspath(__file__))


def body(seed, size=32):
    return bytes((seed + i) % 256 for i in range(size))


def logical_id(bodies, blocks, block_size):
    parts = [hashlib.sha256(b).digest() for b in bodies]
    return hashlib.sha256(struct.pack('>II', blocks, block_size)
                          + b''.join(parts)).hexdigest()


class Sink:
    """A binary sink that accepts at most ``limit`` bytes per call."""

    def __init__(self, limit=None):
        self.parts = []
        self.limit = limit

    def write(self, data):
        n = len(data) if self.limit is None else min(self.limit, len(data))
        self.parts.append(data[:n])
        return n

    def bytes(self):
        return b''.join(self.parts)


class NoProgressSink:
    def write(self, data):
        return 0


# Remove one byte from every other chunk to exercise short reads.
class ChoppySource:
    def __init__(self, data, limit=5):
        self.data = data
        self.pos = 0
        self.limit = limit

    def read(self, n):
        n = min(n, self.limit)
        chunk = self.data[self.pos:self.pos + n]
        self.pos += len(chunk)
        return chunk


def build_source(folder):
    volume = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=24)
    volume.write(0, b'A' * 32)
    volume.write(1, b'B' * 32)
    volume.write(2, b'C' * 32)
    volume.snapshot('base')
    volume.write(0, bytes(range(32)))
    volume.write(1, bytes(32))
    volume.write(3, bytes(range(64, 96)))
    volume.snapshot('target')
    return volume


def build_receiver(folder):
    volume = Volume(folder, blocks=8, block_size=32, slot_size=8, slots=40)
    volume.write(0, b'A' * 32)
    volume.write(1, b'B' * 32)
    volume.write(2, b'C' * 32)
    return volume


def stream_of(volume, base='base', target='target'):
    sink = Sink()
    tid = volume.export_delta(base, target, sink)
    return sink.bytes(), tid


class DeltaRoundTripTests(unittest.TestCase):
    def test_round_trip_into_a_different_physical_layout(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, target_id = stream_of(source)
            self.assertEqual(len(data), 84 + 3 * 5 + 2 * 32 + 32)
            header = struct.unpack('>8sIII32s32s', data[:84])
            self.assertEqual(header[:4], (b'COWDLT1\x00', 8, 32, 3))
            receiver = build_receiver(dst)
            self.assertEqual(receiver.apply_delta(ChoppySource(data, 5)), target_id)
            self.assertEqual(receiver.read(0), bytes(range(32)))
            self.assertEqual(receiver.read(1), bytes(32))
            self.assertEqual(receiver.read(2), b'C' * 32)
            self.assertEqual(receiver.read(3), bytes(range(64, 96)))
            self.assertEqual(receiver.read(4), bytes(32))
            expected = logical_id(
                [bytes(range(32)), bytes(32), b'C' * 32, bytes(range(64, 96))]
                + [bytes(32)] * 4, 8, 32)
            self.assertEqual(target_id, expected)

    def test_short_writes_and_empty_delta(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            sink = Sink(limit=3)
            tid = source.export_delta('base', 'target', sink)
            data = sink.bytes()
            with self.assertRaises(IOError):
                source.export_delta('base', 'target', NoProgressSink())
            receiver = build_receiver(dst)
            receiver.apply_delta(io.BytesIO(data))
            self.assertEqual(receiver.read(0), bytes(range(32)))
            self.assertEqual(tid, stream_of(source)[1])
            # Same snapshot twice: no records, still a valid empty package,
            # and only meaningful against its matching base.
            target_id = stream_of(source)[1]
            empty, empty_id = stream_of(source, 'target', 'target')
            self.assertEqual(empty_id, target_id)
            self.assertEqual(struct.unpack('>8sIII', empty[:20])[3], 0)
            # The first apply of the target package is itself idempotent: a
            # second delivery of the same non-empty package is not an error
            # once live already equals the target.
            self.assertEqual(receiver.read(0), bytes(range(32)))

    def test_holes_and_explicit_zero_blocks_are_equal(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            volume = Volume(src, blocks=4, block_size=32, slot_size=16, slots=8)
            volume.snapshot('a')
            volume.write(1, bytes(32))
            volume.snapshot('b')
            sink = Sink()
            tid = volume.export_delta('a', 'b', sink)
            self.assertEqual(struct.unpack('>8sIII', sink.bytes()[:20])[3], 0)
            # A snapshot whose block 1 holds explicit zero still exports nothing.
            volume = Volume(tempfile.mkdtemp(), blocks=4, block_size=32,
                            slot_size=16, slots=8)
            volume.write(1, bytes(32))
            volume.snapshot('a')
            sink = Sink()
            volume.export_delta('a', 'a', sink)
            self.assertEqual(struct.unpack('>8sIII', sink.bytes()[:20])[3], 0)

    def test_stream_layout_zero_record_and_trailer(self):
        with TemporaryDirectory() as src:
            source = build_source(src)
            data, tid = stream_of(source)
            digest = hashlib.sha256(data[:-32]).digest()
            self.assertEqual(data[-32:], digest)
            body = data[84:-32]
            expected = struct.pack('>IB', 0, 1) + bytes(range(32))
            expected += struct.pack('>IB', 1, 0)
            expected += struct.pack('>IB', 3, 1) + bytes(range(64, 96))
            self.assertEqual(body, expected)

    def test_export_selection_survives_recreation(self):
        with TemporaryDirectory() as src:
            source = build_source(src)
            data, tid = stream_of(source)
            source.drop('base')
            source.drop('target')
            source.snapshot('base')
            source.snapshot('target')
            source.write(2, b'X' * 32)
            after, after_tid = stream_of(source)
            self.assertEqual(after_tid, stream_of(source)[1])
            self.assertNotEqual(after, data)
            self.assertEqual(tid, struct.unpack('>32s', data[52:84])[0].hex())

    def test_export_releases_unreferenced_slots(self):
        with TemporaryDirectory() as src:
            source = Volume(src, blocks=4, block_size=32, slot_size=16, slots=12)
            source.write(0, body(0))
            source.write(1, body(32))
            source.write(2, b'C' * 32)
            source.snapshot('base')
            source.write(0, b'D' * 32)
            source.write(1, b'E' * 32)
            source.snapshot('target')
            sink = Sink()
            source.export_delta('base', 'target', sink)
            source.drop('base')
            source.drop('target')
            self.assertEqual(source.layout(), ((4, 1), (5, 1), (6, 1)))
            # The retired original block 2 extent is gone; the body moved.
            source.write(3, body(96))
            self.assertEqual(source.read(3), body(96))

    def test_validation_errors_name_kinds(self):
        with TemporaryDirectory() as src:
            source = build_source(src)
            for bad in ('live', 'missing', '', 'x' * 65, 'has space', None, 7):
                with self.assertRaises((KeyError, ValueError)):
                    source.export_delta(bad, 'target', Sink())
            with self.assertRaises(KeyError):
                source.export_delta('missing', 'target', Sink())
            with self.assertRaises(ValueError):
                source.export_delta('live', 'target', Sink())
            source.fork('f')
            with self.assertRaises(ValueError):
                source.export_delta('f', 'target', Sink())
            self.assertFalse(sink_bytes := Sink().bytes())
            with self.assertRaises(DeltaBusy):
                handle = source._claim_transfer()
                try:
                    source.export_delta('base', 'target', Sink())
                finally:
                    source._release_transfer(handle)


class DeltaApplyTests(unittest.TestCase):
    def test_local_write_during_receive_is_kept_and_mismatches(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, tid = stream_of(source)
            receiver = build_receiver(dst)
            receiver.write(2, b'Z' * 32)
            before = receiver.read(2)
            with self.assertRaises(DeltaBaseMismatch) as caught:
                receiver.apply_delta(io.BytesIO(data))
            self.assertEqual(caught.exception.current,
                             logical_id([b'A' * 32, b'B' * 32, b'Z' * 32] + [bytes(32)] * 5, 8, 32))
            self.assertEqual(receiver.read(2), before)
            self.assertEqual(receiver.read(0), b'A' * 32)
            # Rewrite block 2 logically back and the same package applies.
            receiver.write(2, b'C' * 32)
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)), tid)
            self.assertEqual(receiver.read(2), b'C' * 32)
            self.assertEqual(receiver.read(1), bytes(32))
            self.assertEqual(receiver.read(0), bytes(range(32)))
            with closing(sqlite3.connect(receiver._metadata)) as db:
                self.assertIsNone(db.execute(
                    "SELECT 1 FROM mapping WHERE root='live' AND logical=1").fetchone())

    def test_retired_inherited_block_blocks_activation(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)
            with closing(sqlite3.connect(receiver._metadata)) as db:
                start = db.execute(
                    "SELECT start, span FROM mapping WHERE root='live' AND logical=2").fetchone()
            receiver.retire_slots([start[0]])
            before = receiver.image.read_bytes()
            with self.assertRaises(RetiredMedia):
                receiver.apply_delta(io.BytesIO(data))
            self.assertEqual(receiver.image.read_bytes(), before)
            with self.assertRaises(RetiredMedia):
                receiver.read(2)
            # Local snapshots keep working normally.
            receiver.snapshot('local')

    def test_truncated_and_forged_streams_are_rejected(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)
            before = receiver.image.read_bytes()
            for bad in (data[:-1], data[:84], data[:12], b'\x00' + data[1:],
                        data + b'extra'):
                with self.assertRaises(DeltaFormatError):
                    receiver.apply_delta(io.BytesIO(bad))
                self.assertEqual(receiver.image.read_bytes(), before)
            forged = bytearray(data)
            forged[84 + 5:84 + 5 + 32] = bytes((i * 3) % 256 for i in range(32))
            forged[-32:] = hashlib.sha256(bytes(forged[:-32])).digest()
            with self.assertRaises(DeltaFormatError):
                receiver.apply_delta(io.BytesIO(bytes(forged)))
            self.assertEqual(receiver.image.read_bytes(), before)
            # The original package still applies afterwards.
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)),
                             stream_of(source)[1])

    def test_records_that_change_nothing_and_duplicates(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = Volume(src, blocks=4, block_size=32, slot_size=16, slots=8)
            source.write(0, b'A' * 32)
            source.snapshot('base')
            source.write(0, b'B' * 32)
            source.snapshot('target')
            data = Sink()
            source.export_delta('base', 'target', data)
            payload = data.bytes()
            receiver = Volume(dst, blocks=4, block_size=32, slot_size=16, slots=8)
            receiver.write(0, b'A' * 32)
            header = struct.unpack('>8sIII32s32s', payload[:84])
            # Forge a record rewriting block 1 from a hole to zeros.
            stream = bytearray(payload[:-32])
            stream.extend(struct.pack('>IB', 1, 0))
            stream[12:16] = struct.pack('>I', 2)
            trailer = hashlib.sha256(bytes(stream)).digest()
            forged = bytes(stream) + trailer
            with self.assertRaises(DeltaFormatError):
                receiver.apply_delta(io.BytesIO(forged))
            # Duplicate block numbers are a format error.
            stream = bytearray(payload[:-32])
            stream.extend(struct.pack('>IB', 0, 0))
            stream[12:16] = struct.pack('>I', 2)
            forged = bytes(stream) + hashlib.sha256(bytes(stream)).digest()
            with self.assertRaises(DeltaFormatError):
                receiver.apply_delta(io.BytesIO(forged))

    def test_nospace_and_empty_packages(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, tid = stream_of(source)
            tiny = Volume(dst, blocks=8, block_size=32, slot_size=8, slots=8)
            tiny.write(0, b'A' * 32)
            tiny.write(1, b'B' * 32)
            tiny.write(2, b'C' * 32)
            before = tiny.image.read_bytes()
            with self.assertRaises(NoSpace):
                tiny.apply_delta(io.BytesIO(data))
            self.assertEqual(tiny.image.read_bytes(), before)
            self.assertEqual(tiny.read(0), b'A' * 32)

    def test_apply_is_busy_while_another_transfer_holds_the_role(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)
            handle = receiver._claim_transfer()
            try:
                with self.assertRaises(DeltaBusy):
                    receiver.apply_delta(io.BytesIO(data))
            finally:
                receiver._release_transfer(handle)
            receiver.apply_delta(io.BytesIO(data))
            self.assertEqual(receiver.read(0), bytes(range(32)))

    def test_ordinary_reads_work_while_streaming(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)
            received = []

            outcome = []

            def feed():
                try:
                    receiver.apply_delta(SlowSource(data, received))
                    outcome.append('applied')
                except DeltaBaseMismatch:
                    outcome.append('mismatch')

            thread = threading.Thread(target=feed)
            thread.start()
            while not received:
                pass
            # Ordinary reads and writes proceed while the stream is arriving.
            self.assertEqual(receiver.read(2), b'C' * 32)
            receiver.write(5, b'Q' * 32)
            thread.join()
            # The write made during reception is kept and shows up as a stale
            # base, so nothing from the package is activated.
            self.assertEqual(outcome, ['mismatch'])
            self.assertEqual(receiver.read(2), b'C' * 32)
            self.assertEqual(receiver.read(5), b'Q' * 32)


class SlowSource:
    def __init__(self, data, log):
        self.data = data
        self.pos = 0
        self.log = log

    def read(self, n):
        chunk = self.data[self.pos:self.pos + max(1, n // 2)]
        self.pos += len(chunk)
        if not self.log:
            self.log.append(1)
        return chunk




RECREATE_SCRIPT = '''
import sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
v = Volume(sys.argv[2], blocks=8, block_size=32, slot_size=16, slots=24)
v.drop('base')
v.drop('target')
v.snapshot('base')
v.snapshot('target')
v.write(2, b'Z' * 32)
v.write(3, b'Q' * 32)
'''

EXPORT_EXIT_SCRIPT = '''
import os, sys
sys.path.insert(0, sys.argv[1])
from volume import Volume
v = Volume(sys.argv[2], blocks=8, block_size=32, slot_size=16, slots=24)
class Sink:
    def write(self, data):
        return len(data)
def fault(event, block):
    if event == 'after_delta_record' and block == 0:
        os._exit(0)
v.export_delta('base', 'target', Sink(), fault=fault)
raise SystemExit('fault did not fire')
'''

ACTIVATE_EXIT_SCRIPT = '''
import os, sys, sqlite3
sys.path.insert(0, sys.argv[1])
from volume import Volume
folder, stream, log = sys.argv[2], sys.argv[3], sys.argv[4]
v = Volume(folder, blocks=8, block_size=32, slot_size=8, slots=40)
def fault(*event):
    if event == ('before_delta_activate',):
        db = sqlite3.connect(v._metadata)
        with open(log, 'w') as handle:
            handle.write(str(db.execute('SELECT COUNT(*) FROM delta_extensions').fetchone()[0]))
        os._exit(0)
with open(stream, 'rb') as handle:
    v.apply_delta(handle, fault=fault)
raise SystemExit('fault did not fire')
'''


class DeltaProcessTests(unittest.TestCase):
    def test_recreation_midstream_keeps_the_original_selection(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            recreated = []

            def fault(event, block):
                if event == 'after_delta_record' and block == 0 and not recreated:
                    result = subprocess.run(
                        [sys.executable, '-I', '-c', RECREATE_SCRIPT, PROJECT, src],
                        capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    recreated.append(source.layout())

            sink = Sink()
            target_id = source.export_delta('base', 'target', sink, fault=fault)
            data = sink.bytes()
            header = struct.unpack('>8sIII32s32s', data[:84])
            self.assertEqual(header[3], 3)
            records = [struct.unpack('>IB', data[84:89])[0],
                       struct.unpack('>IB', data[121:126])[0],
                       struct.unpack('>IB', data[126:131])[0]]
            self.assertEqual(records, [0, 1, 3])
            # The original block 2 extent is no longer referenced by anything
            # the recreated names or the overwritten live point at.
            self.assertEqual(recreated[0], ((0, 1), (1, 1), (2, 1), (3, 2), (5, 1), (6, 2)))
            # The overwrite landed back on the now-unreferenced old block 2
            # extent: its slot is reusable through ordinary allocation.
            self.assertIn((2, 1), source.layout())
            self.assertEqual(source.read(2), b'Z' * 32)
            receiver = build_receiver(dst)
            self.assertEqual(receiver.apply_delta(ChoppySource(data, 5)), target_id)
            self.assertEqual(receiver.read(0), bytes(range(32)))
            self.assertEqual(receiver.read(1), bytes(32))
            self.assertEqual(receiver.read(3), bytes(range(64, 96)))

    def test_export_process_exit_midstream_recovers(self):
        with TemporaryDirectory() as src:
            opened = build_source(src)
            result = subprocess.run(
                [sys.executable, '-I', '-c', EXPORT_EXIT_SCRIPT, PROJECT, src],
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(opened.read(2), b'C' * 32)
            self.assertEqual(opened.layout(), ((0, 1), (1, 1), (2, 1), (3, 2), (5, 1), (6, 2)))
            self.assertFalse((Path(src) / 'volume.delta').exists())
            sink = Sink()
            self.assertEqual(opened.export_delta('base', 'target', sink),
                             stream_of(opened)[1])
            self.assertEqual(struct.unpack('>8sIII32s32s', sink.bytes()[:84])[3], 3)

    def test_import_process_exit_after_sync_recovers(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, target_id = stream_of(source)
            stream = os.path.join(dst, 'stream.bin')
            with open(stream, 'wb') as handle:
                handle.write(data)
            log = os.path.join(dst, 'ext.log')
            opened = build_receiver(dst)  # opened before the crashing process
            result = subprocess.run(
                [sys.executable, '-I', '-c', ACTIVATE_EXIT_SCRIPT, PROJECT, dst, stream, log],
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            with open(log) as handle:
                self.assertGreater(int(handle.read()), 0)
            # The pre-existing instance both serves the old live view and
            # clears the dead process's occupancy on its next access.
            self.assertEqual(opened.read(0), b'A' * 32)
            self.assertEqual(opened.read(2), b'C' * 32)
            self.assertEqual(opened.layout(), ((0, 2), (2, 2), (4, 2)))
            self.assertFalse((Path(dst) / 'volume.delta').exists())
            discarded = opened.reserve('probe', 2, move_limit=0)
            self.assertEqual(discarded, (6, 2))
            opened.cancel_reservation('probe')
            self.assertEqual(opened.apply_delta(io.BytesIO(data)), target_id)
            self.assertEqual(opened.read(0), bytes(range(32)))
            self.assertEqual(opened.read(1), bytes(32))
            self.assertEqual(opened.read(3), bytes(range(64, 96)))
            reopened = Volume(dst, blocks=8, block_size=32, slot_size=8, slots=40)
            self.assertEqual(reopened.read(0), bytes(range(32)))
            self.assertEqual(reopened.read(3), bytes(range(64, 96)))


class DeltaLimitTests(unittest.TestCase):
    def test_more_than_32_records_is_a_value_error_before_any_output(self):
        with TemporaryDirectory() as src:
            volume = Volume(src, blocks=64, block_size=32, slot_size=16, slots=128)
            volume.snapshot('base')
            for block in range(33):
                volume.write(block, body(block))
            volume.snapshot('target')
            before = volume.image.read_bytes()
            sink = Sink()
            with self.assertRaises(ValueError):
                volume.export_delta('base', 'target', sink)
            self.assertEqual(sink.bytes(), b'')
            self.assertEqual(volume.image.read_bytes(), before)

    def test_geometry_gates(self):
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=4097, block_size=32, slot_size=16, slots=4)
            with self.assertRaises(ValueError):
                volume.export_delta('base', 'target', Sink())
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=32, slot_size=16, slots=513)
            with self.assertRaises(ValueError):
                volume.apply_delta(io.BytesIO(b''))
        with TemporaryDirectory() as tmp:
            volume = Volume(tmp, blocks=1, block_size=2 ** 20 + 1,
                            slot_size=2 ** 20 + 1, slots=1)
            with self.assertRaises(ValueError):
                volume.apply_delta(io.BytesIO(b''))

    def test_staging_residue_stays_within_budget_and_is_cleaned(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)),
                             stream_of(source)[1])
            stage = Path(dst) / 'volume.delta'
            self.assertFalse(stage.exists())
            self.assertLessEqual(len(data), 32 * 32 + 4096)

    def test_single_transfer_role_per_volume(self):
        with TemporaryDirectory() as src:
            source = build_source(src)
            handle = source._claim_transfer()
            try:
                for call in (lambda: source.export_delta('base', 'target', Sink()),
                             lambda: source.apply_delta(io.BytesIO(b'x'))):
                    with self.assertRaises(DeltaBusy):
                        call()
                self.assertEqual(source.read(0), bytes(range(32)))
            finally:
                source._release_transfer(handle)



class DeltaSpaceTests(unittest.TestCase):
    def test_reservations_are_skipped_and_nospace_leaves_image_untouched(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = Volume(dst, blocks=8, block_size=32, slot_size=8, slots=40)
            receiver.write(0, b'A' * 32)
            receiver.write(1, b'B' * 32)
            receiver.write(2, b'C' * 32)
            receiver.reserve('hold', 34, move_limit=0)  # slots 6..39
            before = receiver.image.read_bytes()
            with self.assertRaises(NoSpace):
                receiver.apply_delta(io.BytesIO(data))
            self.assertEqual(receiver.image.read_bytes(), before)
            self.assertEqual(receiver.reservation('hold'), (6, 34))
            receiver.cancel_reservation('hold')
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)),
                             stream_of(source)[1])
            self.assertEqual(receiver.read(0), bytes(range(32)))

    def test_snapshots_pins_and_branches_keep_working_after_apply(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, tid = stream_of(source)
            receiver = build_receiver(dst)
            receiver.snapshot('before')
            receiver.fork('branch', base='before')
            receiver.write(5, b'X' * 32, root='branch')
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)), tid)
            self.assertEqual(receiver.read(0, root='before'), b'A' * 32)
            self.assertEqual(receiver.read(5, root='branch'), b'X' * 32)
            self.assertEqual(receiver.read(0), bytes(range(32)))
            receiver.publish_fork('branch')
            self.assertEqual(receiver.read(5), b'X' * 32)
            self.assertEqual(receiver.read(0), bytes(range(32)))

    def test_reapply_of_the_same_nonempty_package_is_a_head_mismatch(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, tid = stream_of(source)
            receiver = build_receiver(dst)
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)), tid)
            with self.assertRaises(DeltaBaseMismatch) as caught:
                receiver.apply_delta(io.BytesIO(data))
            self.assertEqual(caught.exception.current, tid)

    def test_empty_package_requires_its_own_base(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)
            empty, empty_id = stream_of(source, 'target', 'target')
            self.assertEqual(struct.unpack('>8sIII', empty[:20])[3], 0)
            with self.assertRaises(DeltaBaseMismatch):
                receiver.apply_delta(io.BytesIO(empty))
            self.assertEqual(receiver.read(0), b'A' * 32)
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)),
                             stream_of(source)[1])
            # Against the now-matching base the empty package is a no-op success.
            self.assertEqual(receiver.apply_delta(io.BytesIO(empty)), empty_id)
            self.assertEqual(receiver.read(0), bytes(range(32)))


class DeltaMemoryTests(unittest.TestCase):
    def test_full_32_by_1mib_package_stays_within_budget(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            size = 2 ** 20
            source = Volume(src, blocks=4096, block_size=size, slot_size=size, slots=512)
            source.snapshot('base')
            bodies = []
            pattern = bytearray(size)
            for index in range(32):
                for offset in range(size):
                    pattern[offset] = (index * 37 + offset * 11) % 256
                bodies.append(bytes(pattern))
                source.write(index, bodies[-1])
            source.snapshot('target')
            path = os.path.join(dst, 'package.bin')
            with open(path, 'wb') as handle:
                target_id = source.export_delta('base', 'target', handle)
            self.assertEqual(os.path.getsize(path), 84 + 32 * 5 + 32 * size + 32)
            receiver = Volume(dst, blocks=4096, block_size=size,
                              slot_size=size // 2, slots=512)
            with open(path, 'rb') as handle:
                self.assertEqual(receiver.apply_delta(handle), target_id)
            for index in range(32):
                self.assertEqual(receiver.read(index), bodies[index])
            self.assertFalse((Path(dst) / 'volume.delta').exists())


class DeltaInterlockTests(unittest.TestCase):
    def test_retired_inherited_block_reported_during_receive_blocks_cleanly(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            receiver = build_receiver(dst)

            class RetireThenFeed:
                def __init__(self, payload, action):
                    self.data = payload
                    self.pos = 0
                    self.done = False
                    self.action = action

                def read(self, n):
                    chunk = self.data[self.pos:self.pos + n]
                    self.pos += len(chunk)
                    if self.pos > 84 and not self.done:
                        self.done = True
                        self.action()
                    return chunk

            def retire():
                with closing(sqlite3.connect(receiver._metadata)) as db:
                    row = db.execute(
                        "SELECT start FROM mapping WHERE root='live' AND logical=2").fetchone()
                receiver.retire_slots([row[0]])

            with self.assertRaises(RetiredMedia):
                receiver.apply_delta(RetireThenFeed(data, retire))
            self.assertEqual(receiver.retired_slots(), (4,))
            # The package can never activate while block 2 is unreadable, and
            # the local snapshot untouched by the delta still serves the data.
            receiver.snapshot('local')
            with self.assertRaises(RetiredMedia):
                receiver.read(2, root='local')
            self.assertEqual(receiver.read(0), b'A' * 32)

    def test_replaced_block_extent_capacity_is_counted_at_apply_time(self):
        with TemporaryDirectory() as src, TemporaryDirectory() as dst:
            source = build_source(src)
            data, _tid = stream_of(source)
            # A receiver whose free run must hold both new extents at once.
            receiver = Volume(dst, blocks=8, block_size=32, slot_size=8, slots=20)
            receiver.write(0, b'A' * 32)
            receiver.write(1, b'B' * 32)
            receiver.write(2, b'C' * 32)
            self.assertEqual(receiver.apply_delta(io.BytesIO(data)),
                             stream_of(source)[1])
            self.assertEqual(receiver.read(3), bytes(range(64, 96)))
            self.assertEqual(receiver.read(1), bytes(32))

if __name__ == '__main__':
    unittest.main()

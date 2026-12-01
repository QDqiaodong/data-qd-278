import os
from tempfile import TemporaryDirectory

from volume import DeltaBaseMismatch, NoSpace, Volume


GEOMETRY = dict(blocks=4, block_size=32, slot_size=16, slots=4)


def fragmented(volume):
    for block, value in enumerate(b'ABC'):
        volume.write(block, bytes((value,)) * 32)
    volume.snapshot('stable')
    volume.write(1, b'D' * 32)
    volume.drop('stable')


def copy_between_volumes():
    """Copy one snapshot-to-snapshot delta into a second volume."""
    with TemporaryDirectory() as source_folder, TemporaryDirectory() as backup_folder:
        package = os.path.join(source_folder, 'package.bin')
        source = Volume(source_folder, blocks=8, block_size=32, slot_size=16, slots=24)
        source.write(0, b'A' * 32)
        source.write(1, b'B' * 32)
        source.write(2, b'C' * 32)
        source.snapshot('base')
        source.write(0, bytes(range(32)))
        source.write(1, bytes(32))
        source.write(3, bytes(range(64, 96)))
        source.snapshot('target')
        with open(package, 'wb') as sink:
            target_id = source.export_delta('base', 'target', sink)
        # The backup uses a different physical layout but the same logical base.
        backup = Volume(backup_folder, blocks=8, block_size=32, slot_size=8, slots=40)
        backup.write(0, b'A' * 32)
        backup.write(1, b'B' * 32)
        backup.write(2, b'C' * 32)
        with open(package, 'rb') as source_stream:
            try:
                applied = backup.apply_delta(source_stream)
            except DeltaBaseMismatch as stale:
                print(f'Base mismatch: live is {stale.current}; resend from current live')
                return
        changed = [block for block in range(8)
                   if source.read(block, root='base') != source.read(block, root='target')]
        print(f'Delta copied blocks {", ".join(map(str, changed))} -> target id {applied[:8]}...')
        print(f'Backup block 0={backup.read(0)[:4].hex()}, block 1={backup.read(1)[:8].hex()}, '
              f'block 3={backup.read(3)[:4].hex()}')


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        volume = Volume(tmp, **GEOMETRY)
        volume.write(0, b'A' * 32)
        volume.snapshot('before')
        volume.write(0, bytes(range(32)))
        reopened = Volume(tmp, **GEOMETRY)
        print(f'Old={reopened.read(0, root="before")[:1]!r} live={reopened.read(0)[:2].hex()} layout={reopened.layout()}')
        try:
            reopened.write(1, bytes(range(32)))
        except NoSpace as error:
            print(f'Write refused: {error}; image={reopened.image.stat().st_size} bytes')
    copy_between_volumes()

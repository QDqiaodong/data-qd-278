"""End-to-end demo: protect a read-only snapshot against one segment fault.

Builds the 12-slot / 16-byte-slot / 32-byte-block acceptance layout, shows
the zero-budget NoSpace refusal, the budget-2 protection, a retired original
segment recovered from held material, and capacity released by unprotect.

Run:  python3 -B protect_demo.py
"""

import hashlib
import tempfile

from volume import NoSpace, RetiredMedia, Volume

A = hashlib.sha256(b'checkpoint/A').digest()
B = hashlib.sha256(b'checkpoint/B').digest()


def main():
    with tempfile.TemporaryDirectory() as folder:
        volume = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=12)
        # Checkpoint content lives in logical blocks 0 and 1, two slots each.
        volume.write(0, A)
        volume.write(1, B)
        volume.snapshot('checkpoint')
        volume.snapshot('ordinary')
        # A later witness keeps a second physical copy of A and B; then live
        # moves on, and the witness B copy is damaged in place (its digest and
        # mapping remain, so the damage is only detectable by checksum).
        volume.write(2, A)
        volume.write(3, B)
        volume.snapshot('witness')
        volume.write(2, b'w' * 32)
        volume.write(3, b'x' * 32)
        with volume.image.open('r+b') as handle:
            handle.seek(6 * 16)
            handle.write(b'Z' * 32)
        print('layout before protection:', volume.layout())

        # A already has a verified outside copy (the witness A extent at [4,2));
        # B has none and the only healthy free run is the two slots [10,12).
        try:
            volume.protect_snapshot('checkpoint', [0, 1], extra_slot_limit=0)
        except NoSpace as error:
            print(f'protect with budget 0 refused: {error}')
            print('  -> image, layout and registration are unchanged; '
                  'raise the budget or free slots and retry the same call')

        protected = volume.protect_snapshot(
            'checkpoint', [0, 1], extra_slot_limit=2)
        print('protected blocks:', protected)
        print('layout after protection:  ', volume.layout())
        print('registered tuple:', volume.snapshot_protection('checkpoint'))

        # A physical segment of the A original is retired (one bad slot).
        volume.retire_slots([0])
        recovered_a = volume.read(0, root='checkpoint')
        print('checkpoint block 0 after retiring slot 0:',
              'recovered OK' if recovered_a == A else 'MISMATCH')
        try:
            volume.read(0, root='live')
        except RetiredMedia as error:
            print('live block 0 still reports the original error:', error)
        try:
            volume.read(0, root='ordinary')
        except RetiredMedia as error:
            print('ordinary block 0 still reports the original error:', error)

        # Unprotect releases the newly occupied redundancy slots; a plain
        # move_limit=0 reservation immediately takes the freed two-slot run.
        print('unprotect ->', volume.unprotect_snapshot('checkpoint'))
        start, width = volume.reserve('recovered-capacity', 2, move_limit=0)
        print('reserve after unprotect:', (start, width))
        try:
            volume.read(0, root='checkpoint')
        except RetiredMedia as error:
            print('checkpoint after unprotect reports the original error:', error)

        print('image length stays', volume.image.stat().st_size, 'bytes '
              '(12 slots * 16 bytes)')


if __name__ == '__main__':
    main()

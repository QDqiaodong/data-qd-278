from tempfile import TemporaryDirectory

from volume import NoSpace, Volume


GEOMETRY = dict(blocks=4, block_size=32, slot_size=16, slots=4)


def fragmented(volume):
    for block, value in enumerate(b'ABC'):
        volume.write(block, bytes((value,)) * 32)
    volume.snapshot('stable')
    volume.write(1, b'D' * 32)
    volume.drop('stable')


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

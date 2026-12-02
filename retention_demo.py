"""Runnable example for recoverable-snapshot queries and retention batch writes.

Builds a small 8-slot / 16-byte-slot / 32-byte-block volume with two old
recovery points that each exclusively pin one physical slot, then shows:

* ``recoverable_snapshots`` listing the recovery points that can actually
  deliver every required logical block;
* a batch that fits in initially free slots and therefore deletes nothing
  (the call returns ``()``);
* a full volume where an over-strict ``minimum`` refuses with ``NoSpace`` and
  leaves the image, live, snapshots and reservations untouched, so the same
  request is retryable;
* the retention commit with ``minimum=1``: when either single-snapshot deletion
  plan satisfies the bottom line, the input-earlier snapshot is reclaimed;
* the two durability callback events and how to decide whether a batch is
  retryable after ``NoSpace`` or a process exit.

Run from the project directory with:

    python3 -B retention_demo.py
"""

import tempfile

from volume import NoSpace, Volume


def main():
    with tempfile.TemporaryDirectory() as folder:
        volume = Volume(folder, blocks=8, block_size=32, slot_size=16, slots=8)

        first_body = b'F' * 32          # compresses to 11 bytes -> one slot
        second_body = b'S' * 32
        first_new = bytes(range(32))    # incompressible -> two slots
        second_new = bytes(range(32, 64))

        # 'first' pins logical block 0 at slot 0.
        volume.write(0, first_body)
        volume.snapshot('first')
        # Move live block 0 onto a fresh two-slot extent at [1, 3); slot 0 is
        # then held exclusively by 'first'.
        volume.write(0, first_new)
        # 'second' pins logical block 1 at slot 3 (and shares live's block 0
        # extent [1, 3) through its copied mapping).
        volume.write(1, second_body)
        volume.snapshot('second')
        # Move live block 1 onto [4, 6); slot 3 is then held exclusively by
        # 'second'. The healthy free run is now slots 6-7.
        volume.write(1, second_new)
        print('layout after setup:', volume.layout())

        required = [0]
        print('recoverable points:',
              volume.recoverable_snapshots(['first', 'second'], required))

        # 1) A one-slot batch fits the free run [6, 8): no snapshot is deleted.
        deleted = volume.write_with_retention(
            [(2, b'N' * 32)], ['first', 'second'], required, minimum=1)
        print('free-capacity batch deleted:', deleted,
              '| live block 2:', volume.read(2) == b'N' * 32)

        # Fill the last free slot with an ordinary live write.
        volume.write(3, b'M' * 32)
        print('layout after filling:', volume.layout())

        # 2) With minimum=2 every listed snapshot must survive, which only the
        #    empty deletion set allows; there is no free capacity, so NoSpace.
        image_before = volume.image.read_bytes()
        try:
            volume.write_with_retention(
                [(4, b'R' * 32)], ['first', 'second'], required, minimum=2)
        except NoSpace as error:
            print('strict bottom line refused:', error)
        print('NoSpace left the image unchanged:',
              volume.image.read_bytes() == image_before)
        print('-> Nothing was committed: the identical request with a workable '
              'minimum (or after freeing external capacity) is safe to retry.')

        # 3) minimum=1 permits deleting one recovery point. Both single
        #    deletion plans release one usable slot; the tie-break chooses the
        #    snapshot earlier in the input order, i.e. 'first'.
        events = []
        deleted = volume.write_with_retention(
            [(4, b'R' * 32)], ['first', 'second'], required,
            minimum=1, fault=lambda event: events.append(event))
        print('retention batch deleted (input order):', deleted)
        print('durability callbacks observed:', events)
        print('live block 4 now:', volume.read(4) == b'R' * 32)
        print('remaining recoverable points:',
              volume.recoverable_snapshots(['second'], required))
        print("'second' still serves its pinned block:",
              volume.read(1, root='second') == second_body)
        try:
            volume.read(0, root='first')
        except KeyError:
            print("'first' exited and its protection/mapping went with it")
        print('image length stays', volume.image.stat().st_size, 'bytes')

        # Retry guidance after an abnormal process exit:
        # - exit at 'before_retention_decision' (or any interruption before the
        #   durable decision): the next Volume access - including an already
        #   open instance - runs recovery, restores the old state and removes
        #   volume.retention; the same request can be reissued unchanged;
        # - exit at 'after_retention_decision': the batch is already committed
        #   and the selected snapshots are gone; inspect reads instead of
        #   reissuing (the deleted names now resolve to KeyError).
        print('Recovery: reopen (or just use the open Volume) after a crash; '
              'a pre-decision exit is fully undone and the batch is retryable.')


if __name__ == '__main__':
    main()

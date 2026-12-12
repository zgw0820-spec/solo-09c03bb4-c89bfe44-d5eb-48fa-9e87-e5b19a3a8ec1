"""Command line interface for parsing and compacting a magic v2 segment.

Examples:
    python -m app.cli inspect path/to/segment.log
    python -m app.cli compact segment.log out.log --unread-offset 14
"""

import argparse
import json
import sys

from .segment import open_segment
from .compaction import plan_compaction


def _print_summary(view):
    summary = view.to_summary()
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if view.fatal:
        return 1
    for idx, batch in enumerate(view.batches):
        state = view.batch_state(batch)
        print("batch %3d offsets %d-%d state=%s compression=%s "
              "producer=%s epoch=%s"
              % (idx, batch.base_offset, batch.last_offset, state,
                 batch.compression, batch.producer_id,
                 batch.producer_epoch))
    print("\nCommitted key/value view:")
    for rec in view.committed_kv():
        value = "<tombstone>" if rec.value is None else rec.value
        print("  offset=%d key=%r value=%r" % (rec.offset, rec.key, value))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Kafka magic v2 segment workbench CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    inspect_p = sub.add_parser("inspect", help="parse and summarize a .log")
    inspect_p.add_argument("segment")

    compact_p = sub.add_parser("compact", help="export a compacted .log")
    compact_p.add_argument("segment")
    compact_p.add_argument("output")
    compact_p.add_argument("--unread-offset", type=int, required=True)

    args = parser.parse_args(argv)
    view = open_segment(args.segment)
    try:
        if args.command == "inspect":
            return _print_summary(view)

        plan = plan_compaction(view, args.unread_offset).build()
        print(json.dumps(plan.to_dict(), ensure_ascii=False, indent=2))
        stats = plan.write_export(args.output)
        print("\nWrote %s (%d bytes)" % (args.output,
                                         stats["output_bytes"]))
        return 0
    finally:
        view.close()


if __name__ == "__main__":
    sys.exit(main())

"""Command line entry point that (re)generates the sample segments."""

import argparse
import json
import os

from .samples import generate_all


def main():
    parser = argparse.ArgumentParser(
        description="Generate Kafka magic v2 sample .log segments")
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--manifest", default=None,
                        help="optional path to write the JSON manifest")
    args = parser.parse_args()
    manifest = generate_all(args.output_dir)
    if args.manifest:
        with open(args.manifest, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, ensure_ascii=False, indent=2)
    for entry in manifest:
        print("%-22s %8d bytes  %s" % (entry["file"], entry["size"],
                                       entry["title"]))


if __name__ == "__main__":
    main()

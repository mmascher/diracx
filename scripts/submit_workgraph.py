#!/usr/bin/env python3
"""Pack a CWL workgraph, submit it to DiracX and, with --start, start it.

A stand-in for the `dirac` submission command, which does not exist yet: it
packs the files with the CLI's ``pack`` (DIRACGrid/diracx#1120), so the
``dirac:`` hints go beside the document, and calls the workgraph endpoints
(DIRACGrid/diracx#1205). Log in first with ``dirac login``; the server is the
one ``DIRACX_URL`` names.

    python scripts/submit_workgraph.py scripts/workgraphs/demo/demo.cwl --start
    python scripts/submit_workgraph.py path/to/workgraph.cwl --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from diracx.cli.cwl import pack
from diracx.client.aio import AsyncDiracClient
from diracx.client.models import WorkgraphSubmission


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("workgraph", type=Path, help="the workgraph's CWL file")
    parser.add_argument(
        "--start", action="store_true", help="start the workgraph once submitted"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="print the request body instead of submitting it",
    )
    args = parser.parse_args()

    document, hints = pack(args.workgraph)
    if args.dry_run:
        print(json.dumps({"document": document, "hints": hints}, indent=2))
        return

    async with AsyncDiracClient() as api:
        result = await api.transformations.submit_workgraph(
            WorkgraphSubmission(document=document, hints=hints)
        )
        print(f"workgraph {result.workgraph_id}")
        print(f"transformation {result.transformation_id}")
        if args.start:
            await api.transformations.start_workgraph(result.workgraph_id)
            print("started")


if __name__ == "__main__":
    asyncio.run(main())

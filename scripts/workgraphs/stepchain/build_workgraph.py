#!/usr/bin/env python3
"""Build a workgraph that runs a 6-step CMS StepChain request.

Reads the ReqMgr2 request and its PSets, and writes a folder of CWL files
ready for ``scripts/submit_workgraph.py``: the files next to this script made
self-contained, ``stepchain_job.cwl`` with the values of the request, and
``workgraph.cwl``.

    python build_workgraph.py --samples reqmgr2cwl/cwl/samples \
        --jobs 5 --events-per-job 10 /tmp/stepchain
"""

from __future__ import annotations

import argparse
import base64
import gzip
import json
import re
import textwrap
from pathlib import Path
from typing import Any

import yaml

HERE = Path(__file__).parent
TOOLS = ("tools/scram_project.cwl", "tools/pset_tweak.cwl", "tools/cmsrun.cwl")
ENV_SCRIPT = "default: {class: File, location: ../cmssw_env.sh}"
OUTPUT_MODULE = re.compile(r"^process\.(\w+)\s*=\s*cms\.OutputModule\(", re.M)

# The steps whose output stepchain_6steps.cwl keeps
KEPT = [False, False, False, True, True, True]
OUTPUTS = {
    "aodsim": "File",
    "miniaodsim": "File",
    "nanoaodsim": "File",
    "job_reports": "File[]",
    "tweaks": "File[]",
    "logs": "File[]",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument(
        "--samples",
        type=Path,
        required=True,
        help="folder with the request.json and PSets/ of the request",
    )
    parser.add_argument("--jobs", type=int, default=1, help="number of jobs")
    parser.add_argument(
        "--events-per-job", type=int, default=10, help="events each job generates"
    )
    parser.add_argument("output", type=Path, help="folder to write")
    args = parser.parse_args()

    request = load_request(args.samples / "request.json")
    files = {
        name: (HERE / name).read_text()
        for name in ("stepchain_6steps.cwl", "cmssw_step.cwl")
    }
    files |= {name: with_env_script((HERE / name).read_text()) for name in TOOLS}
    files["stepchain_job.cwl"] = dump(stepchain_job(request, args.samples / "PSets"))
    files["workgraph.cwl"] = dump(workgraph(request, args.jobs, args.events_per_job))
    for name, text in files.items():
        path = args.output / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    print(args.output / "workgraph.cwl")


def load_request(path: Path) -> dict[str, Any]:
    """Load a ReqMgr2 request, as it is or as ReqMgr2 wraps it."""
    request = json.loads(path.read_text())
    if isinstance(request.get("result"), list):
        request = request["result"][0]
    if "StepChain" not in request and len(request) == 1:
        (request,) = request.values()
    steps = int(request["StepChain"])
    kept = [bool(request[f"Step{n}"].get("KeepOutput")) for n in range(1, steps + 1)]
    if kept != KEPT:
        raise SystemExit(
            f"stepchain_6steps.cwl keeps the outputs of steps 4, 5 and 6 of 6, "
            f"but this request has KeepOutput {kept}"
        )
    return request


def step_params(request: dict[str, Any], psets: Path, number: int) -> dict[str, Any]:
    """Return the StepParams of one step: what the request fixes for it."""
    step = request[f"Step{number}"]

    def value(key: str) -> Any:
        return step.get(key) or request[key]

    arch = value("ScramArch")
    pset = psets / f"PSet_cmsRun{number}_{step['StepName']}.py"
    modules = OUTPUT_MODULE.findall(pset.read_text())
    # The module the next step reads. The last step has to have only one.
    following = request.get(f"Step{number + 1}", {})
    module = following.get("InputFromOutputModule") or modules[0]
    if module not in modules or (not following and len(modules) != 1):
        raise SystemExit(f"cannot tell the output module of {pset}: it has {modules}")
    return {
        "cmssw_version": value("CMSSWVersion"),
        "scram_arch": arch[0] if isinstance(arch, list) else arch,
        "output_module": module,
        "number_of_threads": int(value("Multicore")),
        "number_of_streams": int(step.get("EventStreams") or 0),
        "memory_mb": int(value("Memory")),
        "pset": embed(pset),
    }


def embed(path: Path) -> dict[str, str]:
    """Return a file as a CWL File that carries its own content.

    DiracX accepts no file given by path, and at most 256 kB per process. The
    DIGI PSet alone is larger, as it lists the pileup files, so the content is
    compressed. ``mtime=0`` makes the same PSet give the same process.
    """
    content = base64.b64encode(gzip.compress(path.read_bytes(), mtime=0)).decode()
    return {"class": "File", "basename": f"{path.name}.gz.b64", "contents": content}


def with_env_script(tool: str) -> str:
    """Write cmssw_env.sh into a tool, in place of its path."""
    if tool.count(ENV_SCRIPT) != 1:
        raise SystemExit("a tool does not take cmssw_env.sh the way expected here")
    script = textwrap.indent((HERE / "cmssw_env.sh").read_text(), " " * 8)
    return tool.replace(
        ENV_SCRIPT,
        "default:\n      class: File\n      basename: cmssw_env.sh\n"
        f"      contents: |\n{script.rstrip()}",
    )


def stepchain_job(request: dict[str, Any], psets: Path) -> dict[str, Any]:
    """Return what one parcel runs: the six steps with the request's values.

    The parcel gives the job's values, so the process is the same however many
    events the jobs have. The defaults let the file be run by itself.
    """
    job_values = ("first_lumi", "first_event", "max_events")
    chain: dict[str, Any] = {name: name for name in job_values}
    for number in range(1, len(KEPT) + 1):
        chain[f"step{number}"] = {"default": step_params(request, psets, number)}
    return {
        "cwlVersion": "v1.2",
        "class": "Workflow",
        "label": "One job of " + request["RequestName"],
        "requirements": {"SubworkflowFeatureRequirement": {}},
        "inputs": {
            "job_index": {"type": "int[]", "default": [0]},
            "first_lumi": {"type": "int", "default": 1},
            "first_event": {"type": "long", "default": 1},
            "max_events": {"type": "int", "default": 10},
        },
        "steps": {
            "chain": {
                "run": "stepchain_6steps.cwl",
                "in": chain,
                "out": list(OUTPUTS),
            }
        },
        "outputs": {
            name: {"type": kind, "outputSource": f"chain/{name}"}
            for name, kind in OUTPUTS.items()
        },
    }


def workgraph(
    request: dict[str, Any], jobs: int, events_per_job: int
) -> dict[str, Any]:
    """Return the workgraph: one transformation, one parcel per job."""
    kept = ["aodsim", "miniaodsim", "nanoaodsim"]
    return {
        "cwlVersion": "v1.2",
        "class": "Workflow",
        "label": request["RequestName"],
        "$namespaces": {"dirac": "https://diracgrid.org/cwl#"},
        "requirements": {"SubworkflowFeatureRequirement": {}},
        "hints": [
            {
                "class": "dirac:Workgraph",
                "schema_version": "1.0",
                "type": "MCStepChain",
            }
        ],
        "inputs": [
            {
                "id": "job_index",
                "type": "int[]",
                "dirac:Feeder": {"name": "Integer", "args": {"max_count": jobs}},
            }
        ],
        "steps": [
            {
                "id": "stepchain",
                "run": "stepchain_job.cwl",
                "hints": [
                    {
                        "class": "dirac:Transformation",
                        "packer": {
                            "name": "EventBased",
                            "args": {"events_per_job": events_per_job},
                        },
                    }
                ],
                "in": [{"id": "job_index", "source": "job_index"}],
                "out": kept,
            }
        ],
        "outputs": [
            {"id": name, "type": "File", "outputSource": f"stepchain/{name}"}
            for name in kept
        ],
    }


def dump(document: dict[str, Any]) -> str:
    return yaml.safe_dump(document, sort_keys=False)


if __name__ == "__main__":
    main()

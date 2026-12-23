"""Tests for the CMS StepChain workgraph of scripts/workgraphs/stepchain."""

from __future__ import annotations

import base64
import gzip
import json
import subprocess
import sys
from pathlib import Path

import pytest
from cwltool.context import LoadingContext
from cwltool.load_tool import load_tool
from cwltool.workflow import default_make_tool

from diracx.cli.cwl import pack

SCRIPT = Path(__file__).parents[2] / "scripts/workgraphs/stepchain/build_workgraph.py"
MODULES = ["RAWSIM", "RAWSIM", "RAWSIM", "AODSIM", "MINIAODSIM", "NANOAODSIM"]


@pytest.fixture
def samples(tmp_path):
    """A 6-step request, and PSets with nothing but their output modules."""
    folder = tmp_path / "samples"
    (folder / "PSets").mkdir(parents=True)
    request = {
        "RequestName": "test_request",
        "StepChain": 6,
        "CMSSWVersion": "CMSSW_10_6_47",
        "ScramArch": ["slc7_amd64_gcc700"],
        "Multicore": 4,
        "Memory": 8000,
    }
    for n, module in enumerate(MODULES, start=1):
        request[f"Step{n}"] = {"StepName": f"name{n}", "KeepOutput": n > 3}
        if n > 1:
            request[f"Step{n}"]["InputFromOutputModule"] = MODULES[n - 2] + "output"
        pset = f"process.{module}output = cms.OutputModule('PoolOutputModule')\n"
        if n == 1:
            pset += "process.LHEoutput = cms.OutputModule('PoolOutputModule')\n"
        (folder / "PSets" / f"PSet_cmsRun{n}_name{n}.py").write_text(pset)
    request["Step3"]["CMSSWVersion"] = "CMSSW_9_4_14_UL_patch1"
    (folder / "request.json").write_text(json.dumps(request))
    return folder


def build(samples: Path, *options: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, SCRIPT, "--samples", samples, *options, samples / "out"],
        capture_output=True,
        text=True,
    )


def type_check(uri: str) -> None:
    """Load a process as cwltool does to run it, which pack does not."""
    context = LoadingContext({"construct_tool_object": default_make_tool})
    load_tool(uri, context)


def test_workgraph_is_ready_to_submit(samples, tmp_path):
    result = build(samples, "--jobs", "5", "--events-per-job", "830")
    assert result.returncode == 0, result.stderr

    # pack also checks that nothing refers to a file outside the document
    document, hints = pack(samples / "out" / "workgraph.cwl")
    assert hints["#main/job_index"]["Feeder"] == {
        "name": "Integer",
        "args": {"max_count": 5},
    }
    assert hints["#main/stepchain"]["Transformation"]["packer"] == {
        "name": "EventBased",
        "args": {"events_per_job": 830},
    }
    # Worker nodes have no JavaScript engine
    assert "InlineJavascriptRequirement" not in json.dumps(document)

    # What a parcel runs, as it is packed for it
    packed = tmp_path / "process.json"
    packed.write_text(json.dumps(document))
    type_check(f"{packed.as_uri()}#stepchain_job.cwl")


def test_request_values(samples):
    assert build(samples).returncode == 0
    document, _ = pack(samples / "out" / "workgraph.cwl")
    (job,) = (e for e in document["$graph"] if e["id"] == "#stepchain_job.cwl")
    (chain,) = job["steps"]
    steps = {
        i["id"].rsplit("/", 1)[-1]: i["default"] for i in chain["in"] if "default" in i
    }

    # The step that has a release of its own, and the others the request's
    assert [steps[f"step{n}"]["cmssw_version"] for n in (1, 3)] == [
        "CMSSW_10_6_47",
        "CMSSW_9_4_14_UL_patch1",
    ]
    # Step 1 has two output modules: the one step 2 reads is passed on
    assert [steps[f"step{n}"]["output_module"] for n in range(1, 7)] == [
        f"{module}output" for module in MODULES
    ]
    content = steps["step1"]["pset"]["contents"]
    assert (
        gzip.decompress(base64.b64decode(content))
        == (samples / "PSets" / "PSet_cmsRun1_name1.py").read_bytes()
    )


def test_refuses_a_request_keeping_other_outputs(samples):
    request = json.loads((samples / "request.json").read_text())
    request["Step1"]["KeepOutput"] = True
    (samples / "request.json").write_text(json.dumps(request))
    result = build(samples)
    assert result.returncode != 0
    assert "KeepOutput" in result.stderr

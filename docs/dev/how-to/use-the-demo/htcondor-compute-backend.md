# Run parcels on HTCondor

The [Transformation System demo](transformation-system.md) completes parcels
with a dummy compute backend that runs nothing. The HTCondor compute backend
runs them instead: it submits one HTCondor job per compute parcel to a
schedd, and records how each job ended.

Until the parcel wrapper exists, each job runs the reference CWL runner,
cwltool, on the parcel's process. The job installs cwltool with pip, so the
worker node needs outbound internet access. It also needs Python 3.9 or later:
where the node's is older, as on EL7 and EL8, the job takes CMSSW's from CVMFS.

This page uses `run_local.sh`, whose environment has the HTCondor Python
bindings on Linux. On macOS, install the bindings yourself, for instance
`python-htcondor` from conda-forge.

## What the backend does

Three periodic or scheduled tasks share the work:

- **`CondorComputeBackendMonitorTask`** claims `Unassigned` compute parcels,
    oldest first, and moves them to `Reserved` on the `condor` backend. It
    schedules one submission per parcel.
- **`CondorSubmitParcelTask`** builds the parcel's job and spools it to the
    schedd. The parcel then becomes `Assigned`. A parcel that can never run,
    such as one whose fed input cannot be told, is failed instead. A schedd
    that cannot be reached is retried.
- **`CondorStatusCollectorTask`** reads the jobs the schedd holds. A job that
    completed with exit code 0 makes its parcel `Done` and its inputs
    `Processed`. A job with another exit code, a held job and a removed job
    make it `Failed`. A job held while its input files are spooled is not
    finished yet. The collector removes no job: finished ones stay in the
    queue, with their output, until you remove them.

A job names its parcel in the `DiracXParcelID` attribute, which is how the
collector finds its parcel. The collector only touches jobs whose parcel is
in its own database on the `condor` backend, so a schedd can be shared.

Each job carries three files:

- `process.json`: the process the parcel runs, as stored at submission;
- `job.json`: the cwltool input object. The step input fed by the
    workgraph's feeder receives a list with one element per input of the
    parcel: a `File` for an input with an LFN, the value of a single-key
    descriptor (`{"seed": 3}` gives `3`), or the descriptor itself. The
    parcel's own parameters are applied on top;
- `run_parcel.sh`: installs cwltool and runs
    `cwltool --no-container process.json#<entry> job.json`.

Three files come back to the job's spool directory on the schedd:

- `parcel.out`: the node, the job's files and environment, cwltool's exit code
    and the files the job ended with;
- `parcel.err`: what the wrapper and cwltool did;
- `parcel-logs.tar.gz`: what the steps logged, whether they failed or not. A
    log of more than 300 kB keeps only its first 100 kB and last 200 kB.

Nothing else is sent back, as a schedd can limit what it accepts: those of
CRAB hold a job that returns more than 5 MB.

With the demo workgraph, a parcel of the seeds 3 and 4 runs `echo 3 4`. For a
real payload, see the
CMS StepChain workgraph in `scripts/workgraphs/stepchain/`.

## Switch it on

The settings are described in the
[environment variables reference](../../../admin/reference/env-variables.md#condorcomputebackendsettings).
`run_local.sh` has a commented-out block for them:

1. Export `CONDOR_TOKEN`, an IDTOKEN the schedd accepts.
2. In `run_local.sh`, turn the dummy backend off: both backends claim
    `Unassigned` compute parcels.
3. Uncomment the `DIRACX_TASKS_CONDOR_COMPUTE_BACKEND_*` lines, and set the
    schedd, the collector and any submit attributes your pool requires.
    Without `SCHEDD_NAME`, the backend submits to the local schedd.
4. Start DiracX with `pixi run local-start`.

Then submit and start a workgraph, for instance the demo one, from a shell
that `pixi run -e default local-shell` opens: its token carries the
`ProductionManagement` property that submitting needs. If your hostname
resolves to `127.0.1.1`, as on Ubuntu, reach DiracX through `localhost`,
where it listens:

```bash
export DIRACX_URL=http://localhost:8000
python scripts/submit_workgraph.py scripts/workgraphs/demo/demo.cwl --start
```

The parcels' jobs appear in the schedd under their attribute. `condor_q`
reads IDTOKENs from files, not from `CONDOR_TOKEN`, so write the token into
its directory first:

```bash
mkdir -p ~/.condor/tokens.d
printf '%s\n' "$CONDOR_TOKEN" > ~/.condor/tokens.d/diracx.token
chmod 600 ~/.condor/tokens.d/diracx.token
condor_q -name <schedd> -pool <collector> \
  -constraint 'DiracXParcelID =!= undefined' -af ClusterId ProcId DiracXParcelID JobStatus
```

## Current limits

- **cwltool stands in for the parcel wrapper.** It is installed with pip in
    every job.
- **No container is started.** `DockerRequirement` is ignored: the whole
    process runs in the operating system the job lands on, which you ask the
    pool for in the submit attributes.
- **No JavaScript engine.** A process with `InlineJavascriptRequirement` fails
    unless the node has Node.js.
- **Outputs are lost.** Nothing stages a parcel's outputs out or registers
    them, and they are not sent back to the schedd: `parcel.out` only lists
    them with their size.
- **Finished jobs pile up in the queue.** Remove them yourself once you have
    looked at them:
    `condor_rm -constraint 'DiracXParcelID =!= undefined && JobStatus == 4'`.
- **One fed input.** The fed input is the only step input sourced from a
    workflow input.
- **A slow or unreachable schedd freezes the worker.** The HTCondor calls
    hold the worker's event loop while they wait, so its connection to Redis
    times out and it restarts, losing the other tasks it was running, such as
    the feeder and packer sweeps.
- **No reconciliation.** A parcel left `Reserved` by a crash, or whose job
    disappears from the queue without finishing, stays as it is.

# A 6-step CMS StepChain as a workgraph

Runs a Monte Carlo StepChain request (GEN-SIM, DIGI, HLT, RECO, MiniAOD,
NanoAOD) with the Transformation System. The six `cmsRun`s are one
transformation, and one job is one parcel.

The CWL is Vijay Chakravarty's, from
[reqmgr2cwl](https://github.com/aspiringmind-code/reqmgr2cwl/tree/3ceeeff1e7f28128007d2b0fc9988af9504b58c2/cwl),
which describes Marco Mascheroni's `execute_stepchain.sh` natively in CWL. It
was changed so that DiracX accepts it and it needs no JavaScript engine, and
each job now gets random seeds of its own.

| File                       | What it is                                                                |
| -------------------------- | ------------------------------------------------------------------------- |
| `stepchain_6steps.cwl`     | The six steps, for any request that keeps the outputs of steps 4, 5 and 6 |
| `cmssw_step.cwl`, `tools/` | One step: `scram project`, PSet tweak, `cmsRun`                           |
| `cmssw_env.sh`             | The CMSSW environment, loaded by every tool                               |
| `build_workgraph.py`       | Writes the files to submit from a request and its PSets                   |

## Build it

The request and its PSets come from a checkout of reqmgr2cwl:

```bash
git clone https://github.com/aspiringmind-code/reqmgr2cwl /tmp/reqmgr2cwl
git -C /tmp/reqmgr2cwl checkout 3ceeeff1
pixi run -e default python scripts/workgraphs/stepchain/build_workgraph.py \
  --samples /tmp/reqmgr2cwl/cwl/samples --jobs 1 --events-per-job 10 /tmp/stepchain
```

- **`workgraph.cwl`** is what you submit. The `Integer` feeder issues the index
    of each job, and the `EventBased` packer turns it into the luminosity
    section and events of that job.
- **`stepchain_job.cwl`** is what each parcel runs. It holds what the request
    fixes, PSets included: they are gzipped and base64-encoded, as DiracX takes
    no file given by path and the DIGI PSet alone is over its limit of 256 kB
    per process.

## Try one job by hand

On lxplus, without DiracX or HTCondor. The files made above are enough: by
default `stepchain_job.cwl` runs the first job, with 10 events.

```bash
cp diracx-logic/src/diracx/logic/transformations/run_parcel.sh /tmp/stepchain/
echo '{}' > /tmp/stepchain/job.json
scp -r /tmp/stepchain lxplus.cern.ch:/tmp/stepchain-test

# on that lxplus node
voms-proxy-init -voms cms -valid 24:00
export X509_USER_PROXY=$(voms-proxy-info -path)
export X509_CERT_DIR=/cvmfs/grid.cern.ch/etc/grid-security/certificates
cd /tmp/stepchain-test
cmssw-el7 -- sh run_parcel.sh stepchain_job.cwl job.json
```

## Run it through HTCondor

Switch the
[HTCondor compute backend](../../../docs/dev/how-to/use-the-demo/htcondor-compute-backend.md)
on, with these attributes. The releases of this request need EL7, and the
pileup is read with a grid proxy.

```bash
voms-proxy-init -voms cms -valid 96:00
export DIRACX_TASKS_CONDOR_COMPUTE_BACKEND_SUBMIT_ATTRIBUTES='{
  "+DESIRED_Sites": "\"T2_CH_CERN\"",
  "+REQUIRED_OS": "\"rhel7\"",
  "+MaxWallTimeMins": "240",
  "request_cpus": "4",
  "request_memory": "8000",
  "request_disk": "20000000",
  "accounting_group": "analysis",
  "x509userproxy": "'"$(voms-proxy-info -path)"'"
}'
```

Restart `pixi run -e default local-start`, then submit from a `local-shell`:

```bash
python scripts/submit_workgraph.py /tmp/stepchain/workgraph.cwl --start
```

## Not done yet

- **Stage-out.** The ROOT files are lost with the job: they are too big to
    send back to the schedd. `parcel.out` lists them with their size, and
    `parcel-logs.tar.gz` has the log and the job report of each step.
- **Several copies of step 1** (`NumCopies`), to use all the cores.
- **Any other shape of request**, such as one that keeps other outputs.

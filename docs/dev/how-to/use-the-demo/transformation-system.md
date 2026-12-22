# Run the Transformation System end to end

This page takes you from a fresh `run_demo.sh` to a finished transformation.
You submit a workgraph with one transformation, its feeder creates 10 inputs,
its packer groups them into 5 parcels, and a dummy compute backend completes
them. At the end, all 10 inputs are `Processed` and all 5 parcels are `Done`.
It takes about 10 minutes, most of it starting the demo.

The [Current limits](#current-limits) section lists what does not work yet.
Every later Transformation System deliverable updates this page.

!!! note

    Submitting a workgraph needs DIRACGrid/diracx#1120 (packing the CWL
    files, with the `dirac:` hints sent beside the document) and
    DIRACGrid/diracx#1205 (the endpoints submitting and starting a
    workgraph). Until both are merged, run the demo from a branch that has
    them.

## Setup the repositories and branches

Clone the repositories and checkout the correct branches:

```bash
git clone git@github.com:DIRACGrid/diracx.git
cd diracx
git remote add marco git@github.com:mmascher/diracx.git
git fetch marco
git checkout marco/ts-e2e-demo -b ts-e2e-demo
cd ..
git clone git@github.com:DIRACGrid/diracx-charts.git
```

## Start the demo

The Transformation System is off by default, and the demo does not create
its database. These values, in
`scripts/workgraphs/demo/transformation-system.values.yaml`, switch it on and
add the database:

```yaml
--8<-- "scripts/workgraphs/demo/transformation-system.values.yaml"
```

The settings must be strings, so they go in a values file: `--set-value`
would turn `true` into a boolean, which the secret holding the settings
refuses.

Start the demo with the file and your clone of `diracx`:

```bash
cd diracx-charts
./run_demo.sh --ci-values ../diracx/scripts/workgraphs/demo/transformation-system.values.yaml ../diracx
```

Write `--ci-values <file>` with a space: `run_demo.sh` does not accept
`--ci-values=<file>`.

When the pods are ready, the script prints how to reach the demo. Set these
in the shell you use for the rest of this page, from the root of your
`diracx` clone:

```bash
export DIRACX_URL=https://<hostname>:8000  # as printed by run_demo.sh
export DIRACX_CA_PATH=<diracx-charts>/.demo/demo-ca.pem
export KUBECONFIG=<diracx-charts>/.demo/kube.conf
```

To check that the Transformation System is on, look for its tasks in the
scheduler's log:

```bash
kubectl logs diracx-demo-task-scheduler-0 | grep "Scheduler periodic tasks"
```

The list should include `transformations:FeederSweepTask`,
`transformations:PackerSweepTask` and
`transformations:DummyComputeBackendMonitorTask`.

## Give the demo user the ProductionManagement property

Only a user with the `ProductionManagement` property can submit or start a
workgraph. The demo's only group, `admin`, has `NormalUser` alone, and no
`dirac internal` command adds a property to an existing group yet. Instead,
edit the demo's configuration repository in the CLI pod and commit the
change:

```bash
kubectl exec deploy/diracx-demo-cli -- bash /entrypoint.sh bash -c '
  cd /cs_store/initialRepo &&
  sed -i "s/^        - NormalUser$/        - NormalUser\n        - ProductionManagement/" default.yml &&
  git -c user.name=demo -c user.email=demo@example.com commit -qam "Give admin ProductionManagement" &&
  sed -n "/admin:/,/Users:/p" default.yml'
```

`/entrypoint.sh` reinstalls the mounted Python packages first, so the
command takes a while and warns about running pip as root. It ends by
printing the `admin` group with both properties.

Then log in. A token carries the properties the group had when it was
issued, so log in after the change:

```bash
pixi run -e default dirac login diracAdmin
```

Open the URL it prints and log in as `admin@example.com` with the password
`password`.

Note: if you have logged in to an earlier demo, remove the cached token:

```bash
rm ~/.cache/diracx/credentials.json
```

and log in again.

## Submit and start the workgraph

The demo workgraph, in `scripts/workgraphs/demo/`, runs `echo` once per
parcel. Its feeder is `Integer`, issuing the seeds 0 to 9, and its packer is
`FixedSize`, grouping them two by two. These are the only feeder and packer
DiracX installs.

There is no `dirac` command to submit a workgraph yet, so use the script
that stands in for it. It packs the CWL files, submits them and, with
`--start`, starts the workgraph:

```bash
pixi run -e default python scripts/submit_workgraph.py scripts/workgraphs/demo/demo.cwl --start
```

It prints the ids of the workgraph and of its transformation, then
`started`. Without `--start`, the workgraph stays `New` and nothing runs.
`--dry-run` prints the request body instead of sending it.

If you get a 403, the services have not read the configuration change yet:
wait a minute, then log in and submit again.

## Watch it run

Three periodic tasks take the transformation through to the end:

- **The feeder sweep** runs every 60 seconds. The `Integer` feeder creates
    10 `Unassigned` inputs.
- **The packer sweep** runs every 60 seconds. `FixedSize` groups the inputs
    into 5 parcels of 2, and the inputs become `Assigned`. If the packer runs
    at the same time as the feeder, it finds nothing yet and packs on its
    next run.
- **The dummy compute backend** looks for `Unassigned` parcels every 10
    seconds and "submits" them: `Unassigned → Reserved → Assigned`. Five
    seconds later it completes each one: `Assigned → Completing → Done`. A
    parcel reaching `Done` moves its inputs to `Processed`.

It all takes 1 to 3 minutes. There is no endpoint to read a transformation's
state yet, so query its database:

```bash
kubectl exec diracx-demo-mysql-0 -- bash -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" TransformationDB -t -e "
  SELECT Status, COUNT(*) FROM Inputs GROUP BY Status;
  SELECT Status, Backend, COUNT(*) FROM Parcels GROUP BY Status, Backend;
  SELECT HEX(TransformationID), Status FROM Transformations;"' 2>/dev/null
```

When the transformation is finished, it shows:

```text
+-----------+----------+
| Status    | COUNT(*) |
+-----------+----------+
| Processed |       10 |
+-----------+----------+
+--------+---------+----------+
| Status | Backend | COUNT(*) |
+--------+---------+----------+
| Done   | dummy   |        5 |
+--------+---------+----------+
```

The transformation itself stays `Active`.

If nothing moves, the log of the worker running these tasks says what each
run did:

```bash
kubectl logs deploy/diracx-demo-task-worker-medium --since=10m | grep -E "feeder|Packed|parcel"
```

A feeder run logs `Running feeder Integer for transformation <id>`, a packer
run logs `Packed transformation <id>: ... parcels_created=5 inputs_assigned=10 ...`, and the dummy backend logs `Simulating the completion of parcel <id>` for each parcel.

## Current limits

- **One transformation per workgraph.** A workgraph must have exactly one
    step, which becomes a compute transformation.
- **Nothing really runs in the demo.** The dummy compute backend stands in
    for both the dispatcher and a real compute backend: every parcel
    succeeds, its command is never executed and it produces no output files.
    The [HTCondor compute backend](htcondor-compute-backend.md) runs parcels
    with cwltool, with `run_local.sh` rather than the demo.
- **One feeder and one packer.** DiracX installs only the `Integer` feeder
    and the `FixedSize` packer. A workgraph naming another plugin is still
    accepted, but every feeder or packer run then fails with
    `No feeder named '<name>' is registered` (or packer).
- **No `dirac` command.** A script stands in for submitting and starting a
    workgraph.
- **No way to read a transformation's state** other than querying the
    database.
- **Granting `ProductionManagement` is manual.** The demo does not give the
    property to anyone, and no `dirac internal` command can add it to an
    existing group.
- **No counters in use.** The TransformationDB defines journalled counters,
    but nothing updates or reads them yet (DIRACGrid/diracx#1085).
- **A transformation never finishes.** It stays `Active` once its inputs are
    all `Processed`.

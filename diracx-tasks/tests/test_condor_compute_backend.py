"""Tests for the HTCondor compute backend tasks, against a fake schedd."""

from __future__ import annotations

import sys
import types
from typing import Any

import pytest
from sqlalchemy import select, update
from uuid_utils import UUID, uuid7

from diracx.core.models.transformation import (
    FeederInput,
    InputStatus,
    ParcelStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import NewComputeParcel
from diracx.db.sql.transformation.schema import Inputs, Parcels, Workgraphs
from diracx.logic.transformations import ParcelJob, submit_workgraph
from diracx.tasks.plumbing.locks import MutexLock
from diracx.tasks.transformations import (
    CondorComputeBackendMonitorTask,
    CondorStatusCollectorTask,
    CondorSubmitParcelTask,
)
from diracx.tasks.transformations import condor_backend as condor_backend_module
from diracx.testing.sqldb import SQLITE_MEMORY_URL, sql_db_with_schema

# The demo workgraph, packed: echo of int[] seeds fed by Integer
DOCUMENT: dict[str, Any] = {
    "$graph": [
        {
            "class": "Workflow",
            "label": "Demo",
            "inputs": [
                {"id": "#main/seeds", "type": {"type": "array", "items": "int"}}
            ],
            "steps": [
                {
                    "id": "#main/echo",
                    "run": "#echo.cwl",
                    "in": [{"id": "#main/echo/seeds", "source": "#main/seeds"}],
                    "out": ["#main/echo/out"],
                }
            ],
            "id": "#main",
            "outputs": [
                {
                    "id": "#main/results",
                    "type": "File",
                    "outputSource": "#main/echo/out",
                }
            ],
        },
        {
            "class": "CommandLineTool",
            "baseCommand": ["echo"],
            "inputs": [
                {
                    "id": "#echo.cwl/seeds",
                    "type": {"type": "array", "items": "int"},
                    "inputBinding": {"position": 1},
                }
            ],
            "outputs": [
                {
                    "id": "#echo.cwl/out",
                    "type": "File",
                    "outputBinding": {"glob": "cwl.stdout"},
                }
            ],
            "id": "#echo.cwl",
            "stdout": "cwl.stdout",
        },
    ],
    "cwlVersion": "v1.2",
    "$namespaces": {"dirac": "https://diracgrid.org/cwl#"},
}
HINTS = {
    "#main": {"Workgraph": {"schema_version": "1.0", "type": "Demo"}},
    "#main/seeds": {"Feeder": {"name": "Integer", "args": {"max_count": 10}}},
    "#main/echo": {
        "Transformation": {"packer": {"name": "FixedSize", "args": {"group_size": 2}}}
    },
}


class FakeSchedd:
    """Records what is submitted and removed; answers queries from ``ads``."""

    def __init__(self) -> None:
        self.submitted: list[dict[str, str]] = []
        self.spooled: list[bool] = []
        self.removed: list[str] = []
        self.ads: list[dict[str, Any]] = []
        self.fail_submit = False

    def submit(self, submit, spool=False):
        if self.fail_submit:
            raise RuntimeError("schedd unreachable")
        assert spool
        self.submitted.append(dict(submit.description))
        return types.SimpleNamespace(cluster=lambda: 41 + len(self.submitted))

    def spool(self, result) -> None:
        self.spooled.append(True)

    def query(self, constraint, projection):
        assert constraint == "DiracXParcelID =!= undefined"
        return list(self.ads)

    def act(self, action, job_ids) -> None:
        assert action == "Remove"
        self.removed.extend(job_ids)


@pytest.fixture
def schedd(monkeypatch) -> FakeSchedd:
    """A fake htcondor2 module whose local schedd is a FakeSchedd."""
    fake = FakeSchedd()
    module = types.ModuleType("htcondor2")
    module.param = {}  # type: ignore[attr-defined]
    module.Schedd = lambda *args: fake  # type: ignore[attr-defined]
    module.Submit = lambda description: types.SimpleNamespace(  # type: ignore[attr-defined]
        description=description
    )
    module.JobAction = types.SimpleNamespace(Remove="Remove")  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "htcondor2", module)
    monkeypatch.delenv("CONDOR_TOKEN", raising=False)
    return fake


@pytest.fixture
async def transformation_db():
    async with sql_db_with_schema(TransformationDB(SQLITE_MEMORY_URL)) as db:
        yield db


@pytest.fixture
async def transformation_id(transformation_db: TransformationDB) -> UUID:
    async with transformation_db as db:
        result = await submit_workgraph(
            DOCUMENT, HINTS, transformation_db=db, vo="lhcb", sub="someone"
        )
    return UUID(str(result.transformation_id))


async def add_parcel(db: TransformationDB, transformation_id: UUID, *seeds) -> UUID:
    parcel_id = uuid7()
    async with db:
        input_ids = await db.insert_unassigned_inputs(
            transformation_id, [FeederInput(descriptor={"seed": s}) for s in seeds]
        )
        process_id, _ = await db.get_compute_facet(transformation_id)
        await db.insert_compute_parcels(
            transformation_id,
            process_id,
            [NewComputeParcel(parcel_id, None, {}, {}, input_ids)],
        )
    return parcel_id


async def parcel_state(db: TransformationDB, parcel_id: UUID):
    async with db:
        return (
            await db.conn.execute(
                select(Parcels.status, Parcels.backend).where(
                    Parcels.parcel_id == parcel_id
                )
            )
        ).one()


@pytest.fixture
def scheduled(monkeypatch) -> list[str]:
    """Capture the submissions the monitor schedules."""
    calls: list[str] = []

    async def fake_schedule(self, *, at_time=None, labels=None):
        calls.append(self.parcel_id)
        return "task-id"

    monkeypatch.setattr(CondorSubmitParcelTask, "schedule", fake_schedule)
    return calls


def test_submission_takes_a_per_parcel_mutex():
    parcel_id = str(uuid7())
    (lock,) = CondorSubmitParcelTask(parcel_id=parcel_id).execution_locks
    assert isinstance(lock, MutexLock)
    assert lock.redis_key == f"lock:mutex:parcel:{parcel_id}"


def test_backend_is_off_by_default():
    assert CondorComputeBackendMonitorTask._enabled is False
    assert CondorStatusCollectorTask._enabled is False


def test_submit_description(tmp_path):
    parcel_id = uuid7()
    job = ParcelJob(process={"$graph": []}, entry="#echo.cwl", job={"seeds": [1]})
    description = condor_backend_module.submit_description(parcel_id, job, tmp_path)

    assert description["executable"] == str(tmp_path / "run_parcel.sh")
    assert description["arguments"] == "process.json#echo.cwl job.json"
    assert description["transfer_input_files"] == (
        f"{tmp_path / 'process.json'}, {tmp_path / 'job.json'}"
    )
    assert description["when_to_transfer_output"] == "ON_EXIT"
    # Not every file the job made
    assert description["transfer_output_files"] == "parcel-logs.tar.gz"
    assert description["+DiracXParcelID"] == f'"{parcel_id}"'
    # Relative, so that it lands in the job's spool directory
    assert description["+UserLog"] == '"parcel.log"'


async def test_parcel_runs_to_done(
    transformation_db: TransformationDB, transformation_id: UUID, schedd, scheduled
):
    parcel_id = await add_parcel(transformation_db, transformation_id, 3, 4)

    # The monitor claims the parcel and schedules its submission
    assert await CondorComputeBackendMonitorTask().execute(transformation_db) == 1
    assert scheduled == [str(parcel_id)]
    assert await parcel_state(transformation_db, parcel_id) == (
        ParcelStatus.RESERVED,
        "condor",
    )

    # The submission spools the job and the parcel becomes Assigned
    task = CondorSubmitParcelTask(parcel_id=str(parcel_id))
    assert await task.execute(transformation_db) == 42
    (submitted,) = schedd.submitted
    assert submitted["+DiracXParcelID"] == f'"{parcel_id}"'
    assert submitted["arguments"] == "process.json#echo.cwl job.json"
    assert schedd.spooled == [True]
    assert (await parcel_state(transformation_db, parcel_id))[0] == (
        ParcelStatus.ASSIGNED
    )

    # A running job leaves the parcel alone
    schedd.ads = [
        {"DiracXParcelID": str(parcel_id), "JobStatus": 2, "ClusterId": 42, "ProcId": 0}
    ]
    assert await CondorStatusCollectorTask().execute(transformation_db) == 0
    assert schedd.removed == []

    # A completed job with exit code 0 makes it Done
    schedd.ads[0] |= {"JobStatus": 4, "ExitCode": 0}
    assert await CondorStatusCollectorTask().execute(transformation_db) == 1
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.DONE
    async with transformation_db as db:
        statuses = set(
            (
                await db.conn.execute(
                    select(Inputs.status).where(Inputs.last_parcel_id == parcel_id)
                )
            ).scalars()
        )
    assert statuses == {InputStatus.PROCESSED}
    # The job stays in the queue, and reading it again changes nothing
    assert await CondorStatusCollectorTask().execute(transformation_db) == 0
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.DONE
    assert schedd.removed == []


@pytest.mark.parametrize(
    "ad",
    [
        {"JobStatus": 4, "ExitCode": 1},
        {"JobStatus": 5},
        {"JobStatus": 3},
    ],
    ids=["non-zero exit", "held", "removed"],
)
async def test_jobs_that_fail(
    transformation_db: TransformationDB, transformation_id: UUID, schedd, scheduled, ad
):
    parcel_id = await add_parcel(transformation_db, transformation_id, 1)
    await CondorComputeBackendMonitorTask().execute(transformation_db)
    await CondorSubmitParcelTask(parcel_id=str(parcel_id)).execute(transformation_db)

    schedd.ads = [
        {"DiracXParcelID": str(parcel_id), "ClusterId": 42, "ProcId": 0, **ad}
    ]
    assert await CondorStatusCollectorTask().execute(transformation_db) == 1
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.FAILED
    assert schedd.removed == []


async def test_a_job_held_while_spooling_is_not_finished(
    transformation_db: TransformationDB, transformation_id: UUID, schedd, scheduled
):
    parcel_id = await add_parcel(transformation_db, transformation_id, 1)
    await CondorComputeBackendMonitorTask().execute(transformation_db)
    await CondorSubmitParcelTask(parcel_id=str(parcel_id)).execute(transformation_db)

    # A spooled job is held until its input files are spooled
    schedd.ads = [
        {
            "DiracXParcelID": str(parcel_id),
            "JobStatus": 5,
            "HoldReasonCode": 16,
            "ClusterId": 42,
            "ProcId": 0,
        }
    ]
    assert await CondorStatusCollectorTask().execute(transformation_db) == 0
    assert (await parcel_state(transformation_db, parcel_id))[0] == (
        ParcelStatus.ASSIGNED
    )
    assert schedd.removed == []


async def test_other_jobs_are_left_alone(transformation_db: TransformationDB, schedd):
    # A finished job of a parcel this database does not have
    schedd.ads = [
        {
            "DiracXParcelID": str(uuid7()),
            "JobStatus": 4,
            "ExitCode": 0,
            "ClusterId": 7,
            "ProcId": 0,
        },
        {"DiracXParcelID": "not-a-uuid", "JobStatus": 4, "ClusterId": 8, "ProcId": 0},
    ]
    assert await CondorStatusCollectorTask().execute(transformation_db) == 0
    assert schedd.removed == []


async def test_an_unrunnable_parcel_is_failed_not_submitted(
    transformation_db: TransformationDB, transformation_id: UUID, schedd, scheduled
):
    parcel_id = await add_parcel(transformation_db, transformation_id, 1)
    await CondorComputeBackendMonitorTask().execute(transformation_db)
    # Without its workgraph, the fed input cannot be told
    async with transformation_db as db:
        await db.conn.execute(update(Workgraphs).values(stripped_spec={}))

    task = CondorSubmitParcelTask(parcel_id=str(parcel_id))
    assert await task.execute(transformation_db) is None
    assert schedd.submitted == []
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.FAILED


async def test_a_schedd_failure_is_retried(
    transformation_db: TransformationDB, transformation_id: UUID, schedd, scheduled
):
    parcel_id = await add_parcel(transformation_db, transformation_id, 1)
    await CondorComputeBackendMonitorTask().execute(transformation_db)
    schedd.fail_submit = True

    task = CondorSubmitParcelTask(parcel_id=str(parcel_id))
    with pytest.raises(RuntimeError, match="unreachable"):
        await task.execute(transformation_db)
    # Still claimed, for the retry
    assert (await parcel_state(transformation_db, parcel_id))[0] == (
        ParcelStatus.RESERVED
    )
    assert task.retry_policy.schedule_retry(1, RuntimeError()) is not None


def test_permanent_errors_are_not_retried():
    policy = CondorSubmitParcelTask.retry_policy
    error = condor_backend_module.UnrunnableParcelError("no workgraph")
    assert policy.schedule_retry(1, error) is None

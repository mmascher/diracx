"""Tests for what the HTCondor compute backend does to parcels."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from sqlalchemy import select
from uuid_utils import UUID, uuid7

from diracx.core.exceptions import ParcelNotFoundError
from diracx.core.models.transformation import (
    FeederInput,
    InputStatus,
    ParcelStatus,
)
from diracx.db.sql import TransformationDB
from diracx.db.sql.transformation.db import NewComputeParcel
from diracx.db.sql.transformation.schema import Inputs, Parcels
from diracx.logic.transformations import (
    UnrunnableParcelError,
    build_parcel_job,
    claim_parcels_for_condor,
    condor_parcels,
    fail_unsubmitted,
    mark_finished,
    mark_submitted,
    submit_workgraph,
)
from diracx.logic.transformations.condor_backend import (
    CONDOR_BACKEND_NAME,
    fed_input_name,
    input_value,
)

EXAMPLES = Path(__file__).parent / "workgraphs"


async def submit_demo(db: TransformationDB) -> UUID:
    """Submit the demo workgraph: an echo of int[] seeds, fed by Integer."""
    document = json.loads((EXAMPLES / "demo.packed.json").read_text())
    hints = json.loads((EXAMPLES / "demo.hints.json").read_text())
    async with db:
        result = await submit_workgraph(
            document, hints, transformation_db=db, vo="lhcb", sub="someone"
        )
    return UUID(str(result.transformation_id))


async def add_parcel(
    db: TransformationDB,
    transformation_id: UUID,
    inputs: list[FeederInput],
    parameters: dict | None = None,
) -> UUID:
    """Feed inputs and pack them all into one Unassigned parcel."""
    parcel_id = uuid7()
    async with db:
        input_ids = await db.insert_unassigned_inputs(transformation_id, inputs)
        process_id, _ = await db.get_compute_facet(transformation_id)
        await db.insert_compute_parcels(
            transformation_id,
            process_id,
            [NewComputeParcel(parcel_id, None, parameters or {}, {}, input_ids)],
        )
    return parcel_id


@pytest.fixture
async def demo(transformation_db: TransformationDB) -> UUID:
    return await submit_demo(transformation_db)


async def parcel_state(db: TransformationDB, parcel_id: UUID):
    async with db:
        return (
            await db.conn.execute(
                select(Parcels.status, Parcels.backend).where(
                    Parcels.parcel_id == parcel_id
                )
            )
        ).one()


async def input_statuses(db: TransformationDB, parcel_id: UUID) -> set[InputStatus]:
    async with db:
        rows = await db.conn.execute(
            select(Inputs.status).where(Inputs.last_parcel_id == parcel_id)
        )
        return {status for (status,) in rows}


# --------------------------------------------------------------------------
# The job a parcel becomes
# --------------------------------------------------------------------------


async def test_build_parcel_job(transformation_db, demo):
    seeds = [FeederInput(descriptor={"seed": n}) for n in (3, 4)]
    parcel_id = await add_parcel(transformation_db, demo, seeds)

    async with transformation_db as db:
        job = await build_parcel_job(parcel_id, transformation_db=db)

    # Every input of the parcel goes to one run
    assert job.job == {"seeds": [3, 4]}
    assert job.entry == "#echo.cwl"
    assert job.arguments == ["process.json#echo.cwl", "job.json"]
    (tool,) = job.process["$graph"]
    assert tool["baseCommand"] == ["echo"]

    files = job.files()
    assert set(files) == {"process.json", "job.json", "run_parcel.sh"}
    assert json.loads(files["job.json"]) == {"seeds": [3, 4]}
    assert "cwltool" in files["run_parcel.sh"]


async def test_build_parcel_job_applies_parameters(transformation_db, demo):
    parcel_id = await add_parcel(
        transformation_db,
        demo,
        [FeederInput(descriptor={"seed": 1})],
        parameters={"partner": "x"},
    )
    async with transformation_db as db:
        job = await build_parcel_job(parcel_id, transformation_db=db)
    assert job.job == {"seeds": [1], "partner": "x"}


async def test_build_parcel_job_unknown_parcel(transformation_db, demo):
    async with transformation_db as db:
        with pytest.raises(ParcelNotFoundError):
            await build_parcel_job(uuid7(), transformation_db=db)


@pytest.mark.parametrize(
    "lfn, descriptor, value",
    [
        ("/lhcb/a.raw", {"Run": 1}, {"class": "File", "location": "/lhcb/a.raw"}),
        (None, {"seed": 7}, 7),
        (None, {"seed": 7, "mask": "1-10"}, {"seed": 7, "mask": "1-10"}),
        (None, None, None),
    ],
)
def test_input_value(lfn, descriptor, value):
    assert input_value(lfn, descriptor) == value


REFERENCE = "proc:sha256-" + "ab" * 32
PROCESS_ID = bytes.fromhex("ab" * 32)


def spec(*step_inputs: dict, inputs=("#main/seeds",)) -> dict:
    return {
        "inputs": [{"id": i} for i in inputs],
        "steps": [{"id": "#main/echo", "run": REFERENCE, "in": list(step_inputs)}],
    }


def test_fed_input_name():
    fed = {"id": "#main/echo/seeds", "source": "#main/seeds"}
    other = {"id": "#main/echo/flag", "default": True}
    assert fed_input_name(spec(fed, other), PROCESS_ID) == "seeds"


@pytest.mark.parametrize(
    "stripped_spec, message",
    [
        (None, "no workgraph"),
        (spec(), "0 inputs sourced"),
        (
            spec(
                {"id": "#main/echo/a", "source": "#main/a"},
                {"id": "#main/echo/b", "source": "#main/b"},
                inputs=("#main/a", "#main/b"),
            ),
            "2 inputs sourced",
        ),
        ({"inputs": [], "steps": []}, "0 steps run the process"),
    ],
)
def test_fed_input_name_refuses(stripped_spec, message):
    with pytest.raises(UnrunnableParcelError, match=message):
        fed_input_name(stripped_spec, PROCESS_ID)


# --------------------------------------------------------------------------
# The parcel's status as its job goes on
# --------------------------------------------------------------------------


async def test_claim_parcels_for_condor(transformation_db, demo):
    first = await add_parcel(
        transformation_db, demo, [FeederInput(descriptor={"seed": 1})]
    )
    second = await add_parcel(
        transformation_db, demo, [FeederInput(descriptor={"seed": 2})]
    )

    # Oldest first, up to the limit
    assert await claim_parcels_for_condor(1, transformation_db=transformation_db) == [
        first
    ]
    assert await parcel_state(transformation_db, first) == (
        ParcelStatus.RESERVED,
        CONDOR_BACKEND_NAME,
    )
    assert await claim_parcels_for_condor(5, transformation_db=transformation_db) == [
        second
    ]
    # Nothing left to claim
    assert await claim_parcels_for_condor(5, transformation_db=transformation_db) == []


async def claimed_parcel(db: TransformationDB, transformation_id: UUID) -> UUID:
    parcel_id = await add_parcel(
        db, transformation_id, [FeederInput(descriptor={"seed": n}) for n in (1, 2)]
    )
    assert await claim_parcels_for_condor(1, transformation_db=db) == [parcel_id]
    return parcel_id


async def test_a_job_that_succeeds(transformation_db, demo):
    parcel_id = await claimed_parcel(transformation_db, demo)
    async with transformation_db as db:
        assert await mark_submitted(parcel_id, transformation_db=db)
        # Only a Reserved parcel is submitted
        assert not await mark_submitted(parcel_id, transformation_db=db)
    assert (await parcel_state(transformation_db, parcel_id))[0] == (
        ParcelStatus.ASSIGNED
    )

    async with transformation_db as db:
        assert await mark_finished(parcel_id, True, transformation_db=db)
        # A job reported twice moves the parcel once
        assert not await mark_finished(parcel_id, True, transformation_db=db)
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.DONE
    assert await input_statuses(transformation_db, parcel_id) == {InputStatus.PROCESSED}


async def test_a_job_that_fails(transformation_db, demo):
    parcel_id = await claimed_parcel(transformation_db, demo)
    async with transformation_db as db:
        await mark_submitted(parcel_id, transformation_db=db)
        assert await mark_finished(parcel_id, False, transformation_db=db)
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.FAILED
    assert InputStatus.ASSIGNED not in await input_statuses(
        transformation_db, parcel_id
    )


async def test_fail_unsubmitted(transformation_db, demo):
    parcel_id = await claimed_parcel(transformation_db, demo)
    async with transformation_db as db:
        assert await fail_unsubmitted(parcel_id, transformation_db=db)
        assert not await fail_unsubmitted(parcel_id, transformation_db=db)
    assert (await parcel_state(transformation_db, parcel_id))[0] == ParcelStatus.FAILED


async def test_condor_parcels(transformation_db, demo):
    claimed = await claimed_parcel(transformation_db, demo)
    unclaimed = await add_parcel(
        transformation_db, demo, [FeederInput(descriptor={"seed": 9})]
    )
    async with transformation_db as db:
        # Only parcels here, on the condor backend
        assert await condor_parcels(
            [claimed, unclaimed, uuid7()], transformation_db=db
        ) == {claimed}
        assert await condor_parcels([], transformation_db=db) == set()

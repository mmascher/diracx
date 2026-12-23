"""What the HTCondor compute backend does to parcels (DX-ADR-003, DX-ADR-005).

The backend submits one HTCondor job per compute parcel and follows it to the
end. It stands in for the dispatcher too: it claims ``Unassigned`` parcels
itself. The HTCondor calls are in ``diracx.tasks.transformations``; these
functions are what needs only the database.

Until the parcel wrapper exists, the job runs the reference CWL runner,
cwltool, on the parcel's process: :func:`build_parcel_job` writes the files
the job carries. A parcel's inputs all go to one run, as a list given to the
tool input that the workgraph's step feeds: an input with an LFN as a
``File``, a descriptor of a single key as its value (``{"seed": 3}`` gives
``3``), any other descriptor as it is. The parcel's own ``Parameters`` are
applied on top.
"""

from __future__ import annotations

import dataclasses
import json
import logging
from importlib.resources import files
from typing import Any

from uuid_utils import UUID

from diracx.core.cwl import entry_identity, format_reference
from diracx.core.exceptions import ProcessNotFoundError
from diracx.core.models.search import (
    ScalarSearchOperator,
    SortDirection,
    VectorSearchOperator,
)
from diracx.core.models.transformation import ParcelStatus, TransformationKind
from diracx.db.sql import TransformationDB

from .parcels import set_parcel_status

logger = logging.getLogger(__name__)

# Recorded in Parcels.Backend
CONDOR_BACKEND_NAME = "condor"

# The names of the files a job carries; the wrapper reads the other two
PROCESS_FILE = "process.json"
JOB_FILE = "job.json"
WRAPPER_FILE = "run_parcel.sh"
# What the wrapper always leaves for HTCondor to send back: the steps' logs
LOGS_FILE = "parcel-logs.tar.gz"


class UnrunnableParcelError(ValueError):
    """The parcel cannot be turned into a cwltool run.

    Retrying cannot change that, so the parcel is failed rather than
    submitted.
    """


@dataclasses.dataclass(frozen=True)
class ParcelJob:
    """What one HTCondor job carries to run a parcel with cwltool.

    Attributes:
        process: The CWL document the parcel runs.
        entry: The ``$graph`` entry to run, or ``None`` if the document is
            a single process.
        job: The cwltool job file: the input object of the run.
    """

    process: dict[str, Any]
    entry: str | None
    job: dict[str, Any]

    @property
    def arguments(self) -> list[str]:
        """The wrapper's arguments: what cwltool runs, then the job file."""
        target = PROCESS_FILE if self.entry is None else f"{PROCESS_FILE}{self.entry}"
        return [target, JOB_FILE]

    def files(self) -> dict[str, str]:
        """Return the files to transfer with the job, by name."""
        return {
            PROCESS_FILE: json.dumps(self.process),
            JOB_FILE: json.dumps(self.job),
            WRAPPER_FILE: files(__package__).joinpath(WRAPPER_FILE).read_text(),
        }


async def claim_parcels_for_condor(
    limit: int, *, transformation_db: TransformationDB
) -> list[UUID]:
    """Claim ``Unassigned`` compute parcels for the HTCondor backend.

    Up to ``limit`` parcels are claimed, oldest first, and moved
    ``Unassigned -> Reserved`` on the ``condor`` backend in a transaction
    opened and committed here. ``Reserved`` is committed before anything is
    submitted, which bounds what a crash can double-submit (DX-ADR-003).

    Args:
        limit: Maximum number of parcels to claim.
        transformation_db: Database, not entered by the caller.

    Returns:
        The parcels claimed.
    """
    async with transformation_db:
        # The parcel identifier is a UUIDv7: key order is creation order
        _, parcels = await transformation_db.search_parcels(
            ["ParcelID"],
            [
                {
                    "parameter": "Status",
                    "operator": ScalarSearchOperator.EQUAL,
                    "value": ParcelStatus.UNASSIGNED,
                },
                {
                    "parameter": "Kind",
                    "operator": ScalarSearchOperator.EQUAL,
                    "value": TransformationKind.COMPUTE,
                },
            ],
            [{"parameter": "ParcelID", "direction": SortDirection.ASC}],
            per_page=limit,
            page=1,
        )
        parcel_ids = [parcel["ParcelID"] for parcel in parcels]
        if not parcel_ids:
            return []
        # Only the parcels still Unassigned are reserved, so a concurrent
        # caller cannot claim the same ones
        claimed = await set_parcel_status(
            parcel_ids,
            ParcelStatus.UNASSIGNED,
            ParcelStatus.RESERVED,
            transformation_db=transformation_db,
            backend=CONDOR_BACKEND_NAME,
        )
    logger.info("Claimed %d parcel(s) for HTCondor", len(claimed))
    return claimed


async def build_parcel_job(
    parcel_id: UUID, *, transformation_db: TransformationDB
) -> ParcelJob:
    """Build what the HTCondor job of a parcel carries.

    Args:
        parcel_id: The parcel.
        transformation_db: Database, in a transaction of the caller.

    Returns:
        The process, the entry to run and the job file.

    Raises:
        diracx.core.exceptions.ParcelNotFoundError: If the parcel has no
            compute facet.
        ProcessNotFoundError: If its process is not stored.
        UnrunnableParcelError: If the step feeding the process cannot be
            told, or the process has no entry with its identity.
    """
    parcel = await transformation_db.get_compute_parcel(parcel_id)
    process_id: bytes = parcel["process_id"]
    process = (await transformation_db.get_processes([process_id])).get(process_id)
    if process is None:
        raise ProcessNotFoundError(process_id)

    job: dict[str, Any] = {}
    if parcel["inputs"]:
        fed = fed_input_name(parcel["stripped_spec"], process_id)
        job[fed] = [input_value(i["lfn"], i["descriptor"]) for i in parcel["inputs"]]
    # What the packer decided for this run, such as a joined input
    job.update(parcel["parameters"])
    return ParcelJob(process=process, entry=entry_of(process, process_id), job=job)


def entry_of(process: dict[str, Any], process_id: bytes) -> str | None:
    """Return the ``$graph`` entry of a stored process that has its identity.

    Args:
        process: A stored process document.
        process_id: Its identity.

    Returns:
        The entry's id, or ``None`` if the document is a single process.

    Raises:
        UnrunnableParcelError: If no entry has that identity.
    """
    if "$graph" not in process:
        return None
    for entry in process["$graph"]:
        entry_id = entry.get("id")
        if (
            isinstance(entry_id, str)
            and entry_identity(process, entry_id) == process_id
        ):
            return entry_id
    raise UnrunnableParcelError(
        f"no entry of the process has identity {process_id.hex()}"
    )


def fed_input_name(stripped_spec: dict[str, Any] | None, process_id: bytes) -> str:
    """Return the name of the process input that a parcel's inputs go to.

    That is the input of the step running the process which is sourced from
    a workflow input: a workgraph has one fed input, and only workflow inputs
    with a feeder have values when it runs.

    Args:
        stripped_spec: The stored workgraph, its steps naming their process
            by reference.
        process_id: The parcel's process.

    Returns:
        The input's name, as the process names it (``seed``).

    Raises:
        UnrunnableParcelError: If no step runs the process, or it does not
            have exactly one input sourced from a workflow input.
    """
    if not stripped_spec:
        raise UnrunnableParcelError("the transformation has no workgraph")
    reference = format_reference(process_id)
    steps = [s for s in _items(stripped_spec.get("steps")) if s.get("run") == reference]
    if len(steps) != 1:
        raise UnrunnableParcelError(f"{len(steps)} steps run the process, not 1")
    workflow_inputs = {i.get("id") for i in _items(stripped_spec.get("inputs"))}
    fed = [
        i
        for i in _items(steps[0].get("in"))
        if isinstance(i.get("source"), str) and i["source"] in workflow_inputs
    ]
    if len(fed) != 1:
        raise UnrunnableParcelError(
            f"the step has {len(fed)} inputs sourced from the workflow, not 1"
        )
    # #main/echo/seed names the process input seed
    return str(fed[0]["id"]).rsplit("/", 1)[-1]


def input_value(lfn: str | None, descriptor: dict[str, Any] | None) -> Any:
    """Return the value one input of a parcel is given to cwltool as.

    Args:
        lfn: The input's LFN, if it is a file.
        descriptor: Its descriptor.

    Returns:
        A ``File`` for an LFN, the value of a single-key descriptor, or the
        descriptor itself.
    """
    if lfn is not None:
        return {"class": "File", "location": lfn}
    if descriptor is not None and len(descriptor) == 1:
        return next(iter(descriptor.values()))
    return descriptor


def _items(value: Any) -> list[dict[str, Any]]:
    """The entries of a list-form CWL field, as the packed document writes it."""
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


async def condor_parcels(
    parcel_ids: list[UUID], *, transformation_db: TransformationDB
) -> set[UUID]:
    """Return which of some parcels are this database's, on the ``condor`` backend.

    A schedd may run the jobs of other DiracX installations, or jobs of
    parcels already forgotten: only the jobs of these parcels are acted on.

    Args:
        parcel_ids: Parcels named by jobs found in the schedd.
        transformation_db: Database, in a transaction of the caller.

    Returns:
        Those that are parcels here, claimed by the ``condor`` backend.
    """
    if not parcel_ids:
        return set()
    _, parcels = await transformation_db.search_parcels(
        ["ParcelID"],
        [
            {
                "parameter": "ParcelID",
                "operator": VectorSearchOperator.IN,
                # The column binds UUIDs, which VectorSearchSpec does not list
                "values": list(parcel_ids),  # type: ignore[typeddict-item]
            },
            {
                "parameter": "Backend",
                "operator": ScalarSearchOperator.EQUAL,
                "value": CONDOR_BACKEND_NAME,
            },
        ],
        [],
        per_page=len(parcel_ids),
        page=1,
    )
    return {parcel["ParcelID"] for parcel in parcels}


async def mark_submitted(
    parcel_id: UUID, *, transformation_db: TransformationDB
) -> bool:
    """Record that a claimed parcel's job was submitted: ``Reserved -> Assigned``.

    Args:
        parcel_id: The parcel.
        transformation_db: Database, in a transaction of the caller.

    Returns:
        True if the parcel moved, False if it was no longer ``Reserved``.
    """
    moved = await set_parcel_status(
        [parcel_id],
        ParcelStatus.RESERVED,
        ParcelStatus.ASSIGNED,
        transformation_db=transformation_db,
    )
    return bool(moved)


async def fail_unsubmitted(
    parcel_id: UUID, *, transformation_db: TransformationDB
) -> bool:
    """Fail a claimed parcel that cannot be submitted.

    ``Reserved`` has no edge to ``Failed``, so it goes through ``Assigned``
    in the caller's transaction, and its inputs follow.

    Args:
        parcel_id: The parcel.
        transformation_db: Database, in a transaction of the caller.

    Returns:
        True if the parcel was failed, False if it was no longer ``Reserved``.
    """
    if not await mark_submitted(parcel_id, transformation_db=transformation_db):
        return False
    return await mark_finished(parcel_id, False, transformation_db=transformation_db)


async def mark_finished(
    parcel_id: UUID, succeeded: bool, *, transformation_db: TransformationDB
) -> bool:
    """Record how a parcel's job ended.

    A success is ``Assigned -> Completing -> Done``; there are no outputs to
    register yet. A failure is ``Assigned -> Failed``. Reaching a final
    status moves the parcel's inputs, in the caller's transaction.

    Args:
        parcel_id: The parcel.
        succeeded: Whether the job succeeded.
        transformation_db: Database, in a transaction of the caller.

    Returns:
        True if the parcel moved, False if it was no longer ``Assigned``.
    """
    if not succeeded:
        moved = await set_parcel_status(
            [parcel_id],
            ParcelStatus.ASSIGNED,
            ParcelStatus.FAILED,
            transformation_db=transformation_db,
        )
        return bool(moved)
    completing = await set_parcel_status(
        [parcel_id],
        ParcelStatus.ASSIGNED,
        ParcelStatus.COMPLETING,
        transformation_db=transformation_db,
    )
    if not completing:
        return False
    await set_parcel_status(
        completing,
        ParcelStatus.COMPLETING,
        ParcelStatus.DONE,
        transformation_db=transformation_db,
    )
    return True

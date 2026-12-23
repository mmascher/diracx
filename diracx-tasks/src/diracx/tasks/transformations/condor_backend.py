"""A compute backend that runs parcels as HTCondor jobs (DX-ADR-003).

It claims ``Unassigned`` compute parcels, submits one HTCondor job per parcel
to a schedd, and follows the jobs to the end. Each job runs cwltool on the
parcel's process, standing in for the parcel wrapper; what it carries is
built by ``diracx.logic.transformations.build_parcel_job``.

The work is split in three tasks:

* :class:`CondorComputeBackendMonitorTask` runs periodically, claims a batch
  of parcels and schedules one :class:`CondorSubmitParcelTask` per parcel;
* :class:`CondorSubmitParcelTask` submits one parcel's job;
* :class:`CondorStatusCollectorTask` runs periodically, reads the jobs the
  schedd holds and records how each finished one ended. Jobs are never
  removed: finished ones stay in the queue, to be looked at.

A job names its parcel in its ``DiracXParcelID`` attribute, so the HTCondor
job id is never stored. The HTCondor Python bindings are imported only when a
schedd is contacted: they are needed only where this backend is enabled.
The schedd is authenticated to with an IDTOKEN from ``CONDOR_TOKEN``.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import logging
import os
import shutil
import tempfile
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any

from pydantic import PositiveInt
from uuid_utils import UUID

from diracx.core.exceptions import ParcelNotFoundError, ProcessNotFoundError
from diracx.core.settings import ServiceSettingsBase
from diracx.db.sql import TransformationDB
from diracx.logic.transformations import (
    ParcelJob,
    UnrunnableParcelError,
    build_parcel_job,
    claim_parcels_for_condor,
    condor_parcels,
    fail_unsubmitted,
    mark_finished,
    mark_submitted,
)
from diracx.logic.transformations.condor_backend import LOGS_FILE, WRAPPER_FILE
from diracx.tasks.plumbing.base_task import BaseTask, PeriodicBaseTask
from diracx.tasks.plumbing.depends import NoTransaction
from diracx.tasks.plumbing.enums import Priority, Size
from diracx.tasks.plumbing.lock_registry import PARCEL
from diracx.tasks.plumbing.locks import BaseLock, MutexLock
from diracx.tasks.plumbing.retry_policies import ExponentialBackoff
from diracx.tasks.plumbing.schedules import IntervalSeconds

logger = logging.getLogger(__name__)

# The job attribute naming the parcel a job runs
PARCEL_ATTRIBUTE = "DiracXParcelID"
# The name of the variable holding the token, not a token
TOKEN_ENV = "CONDOR_TOKEN"  # noqa: S105

# HTCondor's JobStatus values
COMPLETED = 4
HELD = 5
REMOVED = 3
# HTCondor's HoldReasonCode of a spooled job waiting for its input files:
# not a failure, the job is released once they are spooled
SPOOLING_INPUT = 16


class CondorComputeBackendSettings(ServiceSettingsBase):
    """Settings controlling the HTCondor compute backend."""

    model_config = ServiceSettingsBase.model_config | {
        "env_prefix": "DIRACX_TASKS_CONDOR_COMPUTE_BACKEND_",
        "use_attribute_docstrings": True,
    }

    enabled: bool = False
    """Whether the backend's periodic tasks are scheduled."""

    interval_seconds: PositiveInt = 60
    """How often the backend looks for unassigned compute parcels."""

    status_interval_seconds: PositiveInt = 120
    """How often the backend reads the state of its jobs from the schedd."""

    max_parcels_per_cycle: PositiveInt = 100
    """Maximum number of parcels claimed in one run."""

    schedd_name: str | None = None
    """Name of the schedd to submit to; the local schedd if unset."""

    collector_host: str | None = None
    """Collector locating ``schedd_name``; the local one if unset."""

    submit_attributes: dict[str, str] = {}
    """Extra lines of every submit description, such as the sites a pool
    requires (``{"+DESIRED_Sites": "\\"T2_CH_CERN\\""}``)."""


_settings = CondorComputeBackendSettings()


@contextlib.contextmanager
def _schedd() -> Iterator[Any]:
    """Connect to the configured schedd, authenticating with ``CONDOR_TOKEN``.

    The collector takes the token through a ``SecurityContext``, but the
    schedd does not accept one: it reads the token from
    ``SEC_TOKEN_DIRECTORY``, so it is written there for the connection's
    lifetime.
    """
    import htcondor2

    token = os.environ.get(TOKEN_ENV)
    token_dir = tempfile.mkdtemp(prefix="diracx-condor-tokens-")
    try:
        security = None
        if token:
            token_path = Path(token_dir) / "diracx.token"
            token_path.write_text(token)
            token_path.chmod(0o600)
            htcondor2.param["SEC_TOKEN_DIRECTORY"] = token_dir
            security = htcondor2.SecurityContext(token=token)
        if _settings.schedd_name is None:
            yield htcondor2.Schedd()
            return
        collector = htcondor2.Collector(_settings.collector_host, security=security)
        schedd_ad = collector.locate(
            htcondor2.DaemonTypes.Schedd, _settings.schedd_name
        )
        if not schedd_ad:
            raise RuntimeError(
                f"Could not locate schedd {_settings.schedd_name!r} "
                f"via collector {_settings.collector_host!r}"
            )
        yield htcondor2.Schedd(schedd_ad)
    finally:
        shutil.rmtree(token_dir, ignore_errors=True)


def submit_description(
    parcel_id: UUID, job: ParcelJob, workdir: Path
) -> dict[str, str]:
    """Return the submit description of a parcel's job.

    Args:
        parcel_id: The parcel.
        job: What the job carries.
        workdir: Where the job's files were written.

    Returns:
        The submit description, by command.
    """
    inputs = [str(workdir / name) for name in job.files() if name != WRAPPER_FILE]
    description = {
        "universe": "vanilla",
        "executable": str(workdir / WRAPPER_FILE),
        "arguments": " ".join(job.arguments),
        "transfer_input_files": ", ".join(inputs),
        "should_transfer_files": "YES",
        "when_to_transfer_output": "ON_EXIT",
        # Without a list, HTCondor sends back every file the job made, and
        # the schedd holds the job if that is more than it accepts
        "transfer_output_files": LOGS_FILE,
        "output": "parcel.out",
        "error": "parcel.err",
        # The job event log, which condor_watch_q follows. Set as the
        # attribute rather than with "log", which condor_submit makes an
        # absolute path on the submitting machine: kept relative, it lands
        # in the job's spool directory with the output and error
        "+UserLog": '"parcel.log"',
        "request_cpus": "1",
        "request_memory": "2000",
        "request_disk": "2000000",
        f"+{PARCEL_ATTRIBUTE}": f'"{parcel_id}"',
    }
    description.update(_settings.submit_attributes)
    return description


def _submit(parcel_id: UUID, job: ParcelJob) -> int:
    """Submit a parcel's job and spool its files; return the cluster id."""
    import htcondor2

    with tempfile.TemporaryDirectory(prefix=f"diracx-parcel-{parcel_id}-") as tmp:
        workdir = Path(tmp)
        for name, text in job.files().items():
            (workdir / name).write_text(text)
        (workdir / WRAPPER_FILE).chmod(0o755)
        submit = htcondor2.Submit(submit_description(parcel_id, job, workdir))
        with _schedd() as schedd:
            result = schedd.submit(submit, spool=True)
            # The files must still exist while they are spooled
            schedd.spool(result)
    return int(result.cluster())


def _query() -> list[dict[str, Any]]:
    """Return the jobs the schedd holds for parcels."""
    with _schedd() as schedd:
        ads = schedd.query(
            constraint=f"{PARCEL_ATTRIBUTE} =!= undefined",
            projection=[
                PARCEL_ATTRIBUTE,
                "JobStatus",
                "ExitCode",
                "HoldReasonCode",
                "ClusterId",
                "ProcId",
            ],
        )
    return [dict(ad) for ad in ads]


class SubmitRetryPolicy(ExponentialBackoff):
    """Retry a submission, unless the parcel can never be submitted."""

    def schedule_retry(self, attempt: int, exception: Exception) -> datetime | None:
        """Schedule a retry with exponential backoff, or none for a permanent error.

        Args:
            attempt: The current retry attempt number (starting from 1).
            exception: The exception that made the run fail.

        Returns:
            The time of the next retry, or None if the run is not retried.
        """
        if isinstance(
            exception,
            (UnrunnableParcelError, ProcessNotFoundError, ParcelNotFoundError),
        ):
            return None
        return super().schedule_retry(attempt, exception)


@dataclasses.dataclass
class CondorComputeBackendMonitorTask(PeriodicBaseTask):
    """Periodically claim unassigned compute parcels for HTCondor.

    Each run claims up to ``max_parcels_per_cycle`` ``Unassigned`` compute
    parcels, oldest first, and schedules a :class:`CondorSubmitParcelTask`
    for each.
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    _enabled = _settings.enabled
    default_schedule = IntervalSeconds(_settings.interval_seconds)

    async def execute(
        self,
        # The claim is committed before the submissions are scheduled, so a
        # submission never finds its parcel still Unassigned
        transformation_db: Annotated[TransformationDB, NoTransaction()],
    ) -> int:
        """Claim parcels and schedule their submission.

        Args:
            transformation_db: Transformation database, not in a transaction.

        Returns:
            The number of parcels claimed.
        """
        claimed = await claim_parcels_for_condor(
            _settings.max_parcels_per_cycle, transformation_db=transformation_db
        )
        # A crash before the end of this loop leaves parcels Reserved with no
        # submission; reconciling them is an open issue of DX-ADR-003
        for parcel_id in claimed:
            await CondorSubmitParcelTask(parcel_id=str(parcel_id)).schedule()
        return len(claimed)


@dataclasses.dataclass
class CondorSubmitParcelTask(BaseTask):
    """Submit one claimed parcel's job to the schedd.

    Once the job is spooled the parcel moves ``Reserved -> Assigned``. A
    parcel that can never run, such as one whose process is missing, is
    failed instead; a schedd that cannot be reached is retried.
    """

    priority = Priority.NORMAL
    size = Size.SMALL
    retry_policy = SubmitRetryPolicy(base_delay_seconds=30, max_retries=5)

    # Kept as a string: task arguments are serialised with msgpack, which
    # does not know UUIDs
    parcel_id: str

    @property
    def execution_locks(self) -> list[BaseLock]:
        """Return a mutex on the parcel, so it is submitted by one run at a time.

        Returns:
            A mutex lock for the parcel.
        """
        return [MutexLock(PARCEL, self.parcel_id)]

    async def execute(
        self, transformation_db: Annotated[TransformationDB, NoTransaction()]
    ) -> int | None:
        """Submit the parcel's job and record that it was submitted.

        Args:
            transformation_db: Transformation database, not in a transaction:
                none is held open while the schedd is contacted.

        Returns:
            The HTCondor cluster id, or None if the parcel was failed instead.
        """
        parcel_id = UUID(self.parcel_id)
        try:
            async with transformation_db:
                job = await build_parcel_job(
                    parcel_id, transformation_db=transformation_db
                )
        except (UnrunnableParcelError, ProcessNotFoundError) as exc:
            logger.error("Parcel %s cannot run, failing it: %s", parcel_id, exc)
            async with transformation_db:
                await fail_unsubmitted(parcel_id, transformation_db=transformation_db)
            return None

        cluster_id = await asyncio.to_thread(_submit, parcel_id, job)
        logger.info("Submitted parcel %s as HTCondor cluster %d", parcel_id, cluster_id)
        async with transformation_db:
            await mark_submitted(parcel_id, transformation_db=transformation_db)
        return cluster_id


@dataclasses.dataclass
class CondorStatusCollectorTask(PeriodicBaseTask):
    """Periodically record how the backend's finished jobs ended.

    A completed job with exit code 0 makes its parcel ``Done``; any other
    exit code, a held job and a removed one make it ``Failed``. A job held
    while its input files are spooled is not finished. Only the jobs of this
    database's ``condor`` parcels are looked at, and none is removed:
    finished jobs stay in the queue, and recording an outcome a second time
    changes nothing.
    """

    priority = Priority.BACKGROUND
    size = Size.SMALL
    _enabled = _settings.enabled
    default_schedule = IntervalSeconds(_settings.status_interval_seconds)

    async def execute(
        self, transformation_db: Annotated[TransformationDB, NoTransaction()]
    ) -> int:
        """Read the schedd's jobs and record the outcome of the finished ones.

        Args:
            transformation_db: Transformation database, not in a transaction.

        Returns:
            The number of parcels whose outcome was recorded.
        """
        ads = await asyncio.to_thread(_query)
        finished: dict[UUID, tuple[bool, str]] = {}
        for ad in ads:
            status = ad.get("JobStatus")
            if status not in (COMPLETED, HELD, REMOVED):
                continue
            if status == HELD and ad.get("HoldReasonCode") == SPOOLING_INPUT:
                continue
            try:
                parcel_id = UUID(str(ad[PARCEL_ATTRIBUTE]))
            except ValueError:
                continue
            succeeded = status == COMPLETED and ad.get("ExitCode") == 0
            finished[parcel_id] = (succeeded, f"{ad['ClusterId']}.{ad['ProcId']}")
        if not finished:
            return 0

        recorded = 0
        async with transformation_db:
            ours = await condor_parcels(
                list(finished), transformation_db=transformation_db
            )
            for parcel_id in ours:
                succeeded, job_id = finished[parcel_id]
                if await mark_finished(
                    parcel_id, succeeded, transformation_db=transformation_db
                ):
                    recorded += 1
                    logger.info(
                        "Parcel %s %s (HTCondor job %s)",
                        parcel_id,
                        "is Done" if succeeded else "failed",
                        job_id,
                    )
        return recorded

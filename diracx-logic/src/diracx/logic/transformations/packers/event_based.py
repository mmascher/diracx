"""Packer that gives each simulation job its range of events (DX-ADR-006)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator, Mapping
from typing import TYPE_CHECKING

from pydantic import PositiveInt

from diracx.core.models.transformation import (
    BadInput,
    ComputeParcel,
    InputStatus,
    Packer,
    PackerInput,
    PluginArgs,
)


class EventBasedPackerArgs(PluginArgs):
    """Arguments of the event-based packer."""

    events_per_job: PositiveInt
    """Number of events each parcel generates."""


async def event_based_packer(
    *,
    packer_args: EventBasedPackerArgs,
    inputs: AsyncIterator[PackerInput],
    flush: bool,
    feeder_active: bool,
    input_overview: Mapping[InputStatus, int],
) -> AsyncGenerator[ComputeParcel | BadInput, None]:
    """Make one parcel per input, generating ``events_per_job`` events.

    An input is the index of a job, counted from 0, as the ``Integer`` feeder
    issues them in ``descriptor["seed"]``. Job ``n`` gets a luminosity section
    of its own and the events that follow those of job ``n - 1``, as the
    parameters ``first_lumi``, ``first_event`` and ``max_events`` of the
    process it runs. Both are counted from 1.

    Args:
        packer_args: The packer's arguments.
        inputs: The claimed ``Unassigned`` inputs.
        flush: Part of the packer contract, unused here as no input is held
            back.
        feeder_active: Part of the packer contract, unused here likewise.
        input_overview: Part of the packer contract, unused here likewise.

    Yields:
        One compute parcel per input, or a rejection if it has no job index.
    """
    events = packer_args.events_per_job
    async for packer_input in inputs:
        index = packer_input.descriptor.get("seed")
        # bool is an int to Python, but true is not a job index
        if not isinstance(index, int) or isinstance(index, bool) or index < 0:
            yield BadInput(
                input_id=packer_input.input_id,
                reason=f"seed must be a job index counted from 0, not {index!r}",
            )
            continue
        yield ComputeParcel(
            input_ids=[packer_input.input_id],
            parameters={
                "first_lumi": index + 1,
                "first_event": index * events + 1,
                "max_events": events,
            },
        )


if TYPE_CHECKING:
    # Only mypy reads this: it fails if the packer stops matching the contract
    _: Packer[EventBasedPackerArgs] = event_based_packer

from __future__ import annotations

import pytest
from pydantic import ValidationError
from uuid_utils.compat import uuid7

from diracx.core.models.transformation import BadInput, ComputeParcel, PackerInput
from diracx.logic.transformations import PACKER_KIND, load_plugin
from diracx.logic.transformations.packers import (
    EventBasedPackerArgs,
    event_based_packer,
)


async def pack(*descriptors: dict, events_per_job: int):
    """Pack one input per descriptor; return the inputs and the proposals."""
    inputs = [PackerInput(input_id=uuid7(), descriptor=d) for d in descriptors]

    async def stream():
        for packer_input in inputs:
            yield packer_input

    proposals = [
        proposal
        async for proposal in event_based_packer(
            packer_args=EventBasedPackerArgs(events_per_job=events_per_job),
            inputs=stream(),
            # Nothing is ever held back for a later run
            flush=False,
            feeder_active=True,
            input_overview={},
        )
    ]
    return inputs, proposals


async def test_each_job_follows_the_one_before():
    inputs, proposals = await pack(
        {"seed": 0}, {"seed": 1}, {"seed": 2}, events_per_job=10
    )
    assert proposals == [
        ComputeParcel(
            input_ids=[packer_input.input_id],
            parameters={
                "first_lumi": lumi,
                "first_event": first_event,
                "max_events": 10,
            },
        )
        for packer_input, lumi, first_event in zip(
            inputs, (1, 2, 3), (1, 11, 21), strict=True
        )
    ]


async def test_a_wmagent_job():
    # Job 38 of SMP-RunIISummer20UL17pp5TeVwmLHEGS-00007, 830 events per job
    _, (parcel,) = await pack({"seed": 37}, events_per_job=830)
    assert parcel.parameters == {
        "first_lumi": 38,
        "first_event": 30711,
        "max_events": 830,
    }


@pytest.mark.parametrize(
    "descriptor", [{}, {"seed": -1}, {"seed": "3"}, {"seed": True}, {"seed": 1.5}]
)
async def test_an_input_without_a_job_index_is_rejected(descriptor):
    (bad, good), proposals = await pack(descriptor, {"seed": 4}, events_per_job=10)
    assert isinstance(proposals[0], BadInput)
    assert proposals[0].input_id == bad.input_id
    assert "job index" in proposals[0].reason
    # The others are still packed
    assert proposals[1].input_ids == [good.input_id]


@pytest.mark.parametrize("kwargs", [{}, {"events_per_job": 0}])
def test_events_per_job_is_required_and_positive(kwargs):
    with pytest.raises(ValidationError):
        EventBasedPackerArgs(**kwargs)


def test_event_based_packer_is_registered():
    assert load_plugin(PACKER_KIND, "EventBased") == (
        event_based_packer,
        EventBasedPackerArgs,
    )

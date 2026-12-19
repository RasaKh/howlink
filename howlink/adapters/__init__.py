"""HowLink digital and mesh link adapters."""

from __future__ import annotations

from howlink.adapters.aprs_is import (
    AprsIsAdapter,
    MockAprsIsServer,
    aprs_passcode,
    parse_aprs_wx,
    parse_tnc2_frame,
)
from howlink.adapters.crowcall import CrowCallAdapter, SimCrowcallBus
from howlink.adapters.meshtastic import (
    MESHTASTIC_MAX_UTF8_BYTES,
    MeshtasticAdapter,
    SimMeshtasticBus,
)
from howlink.adapters.pipe import PipeAdapter
from howlink.adapters.reticulum import ReticulumAdapter, SimReticulumBus

__all__ = [
    "AprsIsAdapter",
    "CrowCallAdapter",
    "MESHTASTIC_MAX_UTF8_BYTES",
    "MeshtasticAdapter",
    "MockAprsIsServer",
    "PipeAdapter",
    "ReticulumAdapter",
    "SimCrowcallBus",
    "SimMeshtasticBus",
    "SimReticulumBus",
    "aprs_passcode",
    "parse_aprs_wx",
    "parse_tnc2_frame",
]

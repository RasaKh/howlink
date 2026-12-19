"""HowLink digital and mesh link adapters."""

from __future__ import annotations

from howlink.adapters.crowcall import CrowCallAdapter, SimCrowcallBus
from howlink.adapters.meshtastic import (
    MESHTASTIC_MAX_UTF8_BYTES,
    MeshtasticAdapter,
    SimMeshtasticBus,
)
from howlink.adapters.pipe import PipeAdapter
from howlink.adapters.reticulum import ReticulumAdapter, SimReticulumBus

__all__ = [
    "CrowCallAdapter",
    "MESHTASTIC_MAX_UTF8_BYTES",
    "MeshtasticAdapter",
    "PipeAdapter",
    "ReticulumAdapter",
    "SimCrowcallBus",
    "SimMeshtasticBus",
    "SimReticulumBus",
]

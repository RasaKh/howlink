"""HOWLINK core package."""

from __future__ import annotations

from .bus import BusEvent, EventBus, EventQueue
from .models import (
    AdapterCapabilities,
    Artifact,
    Contact,
    ContactEndpoint,
    Direction,
    Envelope,
    EnvelopeKind,
    EnvelopeStatus,
    PeerInfo,
    RegulatoryDomain,
    RelayRule,
    RigProfile,
    RigState,
    SendRequest,
    SendResult,
    compute_thread_key,
    new_id,
    normalize_address,
)
from .plugins import AdapterContext, AdapterRegistry, LinkAdapter, default_registry
from .relay import ForwardPlan, ForwardPlanner, RelayEngine
from .store import ArtifactStore, Store, sanitize_filename, sniff_mime

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "new_id",
    "Direction",
    "EnvelopeKind",
    "EnvelopeStatus",
    "RegulatoryDomain",
    "Envelope",
    "ContactEndpoint",
    "Contact",
    "Artifact",
    "PeerInfo",
    "AdapterCapabilities",
    "SendRequest",
    "SendResult",
    "RelayRule",
    "RigProfile",
    "RigState",
    "normalize_address",
    "compute_thread_key",
    "ArtifactStore",
    "Store",
    "sanitize_filename",
    "sniff_mime",
    "BusEvent",
    "EventBus",
    "EventQueue",
    "AdapterContext",
    "LinkAdapter",
    "AdapterRegistry",
    "default_registry",
    "ForwardPlan",
    "ForwardPlanner",
    "RelayEngine",
]

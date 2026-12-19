"""Link adapter contracts, runtime context, and explicit plugin registry."""

from __future__ import annotations

import importlib
import importlib.metadata
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Callable, ClassVar

from .models import (
    AdapterCapabilities,
    Artifact,
    Envelope,
    PeerInfo,
    SendRequest,
    SendResult,
)

logger = logging.getLogger(__name__)

BUILTIN_ADAPTERS: dict[str, str] = {
    "pipe": "howlink.adapters.pipe:PipeAdapter",
    "crowcall": "howlink.adapters.crowcall:CrowCallAdapter",
    "fldigi": "howlink.adapters.fldigi:FldigiAdapter",
    "js8call": "howlink.adapters.js8call:Js8CallAdapter",
    "aprs": "howlink.adapters.aprs:AprsAdapter",
    "aprs_is": "howlink.adapters.aprs_is:AprsIsAdapter",
    "meshtastic": "howlink.adapters.meshtastic:MeshtasticAdapter",
    "lxmf": "howlink.adapters.reticulum:ReticulumAdapter",
    "sstv": "howlink.adapters.sstv:SstvAdapter",
}


@dataclass(slots=True)
class AdapterContext:
    emit_rx: Callable[[Envelope], Any]
    update_status: Callable[..., Any]
    store_artifact: Callable[..., Artifact]
    emit_peer: Callable[[PeerInfo], Any]
    emit_link_state: Callable[..., Any]
    emit_event: Callable[..., Any]
    radio_manager: Any = None


class LinkAdapter(ABC):
    """Base contract implemented by every HOWLINK transport adapter."""

    kind: ClassVar[str] = ""
    display_name: ClassVar[str] = ""

    def __init__(
        self,
        link_id: str,
        config: dict[str, Any],
        ctx: AdapterContext,
    ) -> None:
        self.link_id = link_id
        self.config = dict(config)
        self.ctx = ctx

    @abstractmethod
    def start(self) -> None:
        """Start background I/O for this adapter."""

    @abstractmethod
    def stop(self) -> None:
        """Stop background I/O and release resources."""

    @abstractmethod
    def capabilities(self) -> AdapterCapabilities:
        """Return static or current transport capabilities."""

    @abstractmethod
    def send(self, req: SendRequest) -> SendResult:
        """Transmit or enqueue a SendRequest."""

    def is_busy(self) -> bool:
        return False

    def set_mode(self, mode: str) -> dict[str, Any]:
        raise NotImplementedError(f"{self.kind or type(self).__name__} does not support set_mode")

    def announce(self) -> SendResult | None:
        return None

    def abort_tx(self) -> bool:
        return False

    def health(self) -> dict[str, Any]:
        return {
            "ok": True,
            "link_id": self.link_id,
            "kind": self.kind,
            "busy": self.is_busy(),
        }

    def activate(self, rig_ctx: Any = None) -> None:
        return None

    def park(self, *, force: bool = False, timeout_s: float = 5.0) -> None:
        return None


def _import_adapter_class(spec: str) -> type[LinkAdapter]:
    if not spec or ":" not in spec:
        raise ValueError(f"invalid adapter spec {spec!r}; expected 'pkg.mod:ClassName'")
    module_name, attr_name = spec.split(":", 1)
    module_name = module_name.strip()
    attr_name = attr_name.strip()
    if not module_name or not attr_name:
        raise ValueError(f"invalid adapter spec {spec!r}; expected 'pkg.mod:ClassName'")
    module = importlib.import_module(module_name)
    cls = getattr(module, attr_name)
    if not isinstance(cls, type) or not issubclass(cls, LinkAdapter):
        raise TypeError(f"{spec!r} is not a LinkAdapter subclass")
    return cls


class AdapterRegistry:
    """Registry supporting built-in lazy refs, entry_points, and explicit modules."""

    ENTRY_POINT_GROUP = "howlink.adapters"

    def __init__(self, builtins: dict[str, str] | None = None) -> None:
        self._builtins: dict[str, str] = (
            dict(BUILTIN_ADAPTERS) if builtins is None else dict(builtins)
        )
        self._explicit: dict[str, type[LinkAdapter]] = {}
        self._entry_point_refs: dict[str, Any] = {}
        self._entry_points_loaded = False

    def _load_entry_points(self) -> None:
        if self._entry_points_loaded:
            return
        self._entry_points_loaded = True
        try:
            eps = importlib.metadata.entry_points(group=self.ENTRY_POINT_GROUP)
        except Exception:
            logger.exception("failed reading entry_points for %s", self.ENTRY_POINT_GROUP)
            return
        for ep in eps:
            kind = ep.name.strip().lower()
            if kind and kind not in self._entry_point_refs:
                self._entry_point_refs[kind] = ep

    def register(self, cls: type[LinkAdapter], *, kind: str | None = None) -> None:
        if not isinstance(cls, type) or not issubclass(cls, LinkAdapter):
            raise TypeError("adapter class must inherit from LinkAdapter")
        resolved_kind = (kind or cls.kind).strip().lower()
        if not resolved_kind:
            raise ValueError("adapter class must define a non-empty 'kind'")
        self._explicit[resolved_kind] = cls

    def register_module(self, spec: str, *, kind: str | None = None) -> type[LinkAdapter]:
        """Explicitly load and register an adapter class from 'pkg.mod:ClassName'."""
        cls = _import_adapter_class(spec)
        self.register(cls, kind=kind)
        return cls

    def available(self) -> list[str]:
        self._load_entry_points()
        kinds = set(self._builtins) | set(self._entry_point_refs) | set(self._explicit)
        return sorted(kinds)

    def resolve(self, kind: str) -> type[LinkAdapter]:
        key = (kind or "").strip().lower()
        if key in self._explicit:
            return self._explicit[key]

        self._load_entry_points()
        if key in self._entry_point_refs:
            cls = self._entry_point_refs[key].load()
            if not isinstance(cls, type) or not issubclass(cls, LinkAdapter):
                raise TypeError(f"entry point {key!r} is not a LinkAdapter subclass")
            self._explicit[key] = cls
            return cls

        if key in self._builtins:
            cls = _import_adapter_class(self._builtins[key])
            self._explicit[key] = cls
            return cls

        raise KeyError(f"unknown adapter kind: {kind!r}")

    def create(
        self,
        kind: str,
        link_id: str,
        config: dict[str, Any],
        ctx: AdapterContext,
    ) -> LinkAdapter:
        cls = self.resolve(kind)
        return cls(link_id=link_id, config=config, ctx=ctx)


default_registry = AdapterRegistry()

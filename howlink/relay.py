"""Forward planning, Part-97 regulatory guardrails, and rule-based relay engine."""

from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from .bus import BusEvent, EventBus
from .models import (
    Direction,
    Envelope,
    EnvelopeKind,
    RegulatoryDomain,
    RelayRule,
    normalize_address,
)
from .plugins import LinkAdapter
from .store import Store

logger = logging.getLogger(__name__)

MAX_RELAY_HOPS_LIMIT = 3
DEFAULT_DEDUP_TTL_S = 3600.0

LOOP_TAG_RE = re.compile(r"^\[hl:([0-9a-fA-F]{8}):(\d+)\]\s*")
RAW_LOOP_TAG_RE = re.compile(r"^hl:([0-9a-fA-F]{8}):(\d+)$")


def make_origin_tag(origin_id: str) -> str:
    """Derive a stable 8-hex origin identifier for loop detection."""
    return hashlib.sha256((origin_id or "").encode("utf-8")).hexdigest()[:8]


def parse_loop_tag(loop_tag: str = "", text: str = "") -> tuple[str, int]:
    """Extract (origin8, hop_count) from envelope.loop_tag or leading text prefix."""
    tag = (loop_tag or "").strip()
    if tag:
        m = RAW_LOOP_TAG_RE.match(tag)
        if m:
            return m.group(1).lower(), int(m.group(2))
        m2 = LOOP_TAG_RE.match(tag)
        if m2:
            return m2.group(1).lower(), int(m2.group(2))
    if text:
        m3 = LOOP_TAG_RE.match(text)
        if m3:
            return m3.group(1).lower(), int(m3.group(2))
    return "", 0


def _strip_loop_prefix(text: str) -> str:
    return LOOP_TAG_RE.sub("", text or "", count=1)


def _truncate_utf8(text: str, max_bytes: int, suffix: str = "...") -> tuple[str, bool]:
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text, False
    if max_bytes <= 0:
        return "", True
    suf_bytes = suffix.encode("utf-8")
    if max_bytes <= len(suf_bytes):
        clipped = encoded[:max_bytes].decode("utf-8", errors="ignore")
        return clipped, True
    budget = max_bytes - len(suf_bytes)
    clipped = encoded[:budget].decode("utf-8", errors="ignore")
    return clipped + suffix, True


def _format_position_text(envelope: Envelope) -> str:
    src = envelope.raw_meta
    rf = envelope.rf_meta
    lat = src.get("lat", rf.get("lat"))
    lon = src.get("lon", rf.get("lon"))
    alt = src.get("alt_m", rf.get("alt_m"))
    parts: list[str] = []
    if lat is not None and lon is not None:
        try:
            parts.append(f"POS {float(lat):.5f},{float(lon):.5f}")
        except (TypeError, ValueError):
            parts.append(f"POS {lat},{lon}")
    else:
        parts.append("POS")
    if alt is not None:
        parts.append(f"alt={alt}m")
    body = _strip_loop_prefix(envelope.text).strip()
    if body:
        parts.append(body)
    return " ".join(parts)


@dataclass(slots=True)
class ForwardPlan:
    ok: bool
    src_envelope_id: str
    dst_link_id: str
    dst_link_kind: str
    recipient: str
    kind: EnvelopeKind
    text: str = ""
    artifact_id: str | None = None
    mode: str = ""
    loop_tag: str = ""
    hop_count: int = 1
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    blocked_reason: str = ""
    truncated: bool = False
    byte_len: int = 0
    max_text_bytes: int | None = None
    degraded_from_kind: str | None = None
    requires_declassify_confirm: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "src_envelope_id": self.src_envelope_id,
            "dst_link_id": self.dst_link_id,
            "dst_link_kind": self.dst_link_kind,
            "recipient": self.recipient,
            "kind": self.kind.value,
            "text": self.text,
            "artifact_id": self.artifact_id,
            "mode": self.mode,
            "loop_tag": self.loop_tag,
            "hop_count": self.hop_count,
            "warnings": list(self.warnings),
            "errors": list(self.errors),
            "blocked_reason": self.blocked_reason,
            "truncated": self.truncated,
            "byte_len": self.byte_len,
            "max_text_bytes": self.max_text_bytes,
            "degraded_from_kind": self.degraded_from_kind,
            "requires_declassify_confirm": self.requires_declassify_confirm,
        }


def _is_raw_encrypted(envelope: Envelope) -> bool:
    return bool(
        envelope.raw_meta.get("raw_encrypted")
        or envelope.raw_meta.get("encrypted_payload")
    )


def _is_source_encryption_active(
    envelope: Envelope, get_adapter: Callable[[str], LinkAdapter | None]
) -> bool:
    if envelope.raw_meta.get("encryption_active"):
        return True
    src_adapter = get_adapter(envelope.link_id)
    if src_adapter is None:
        return False
    try:
        return bool(src_adapter.capabilities().encryption_active)
    except Exception:
        return False


class ForwardPlanner:
    """Validate and prepare an envelope for forwarding across links."""

    def __init__(
        self,
        store: Store,
        get_adapter: Callable[[str], LinkAdapter | None],
    ) -> None:
        self.store = store
        self.get_adapter = get_adapter

    def plan(
        self,
        envelope: Envelope,
        dst_link_id: str,
        *,
        recipient: str = "",
        mode: str = "",
        truncate_text: bool = False,
        confirm_declassify_to_amateur: bool = False,
        max_hops: int = 1,
        include_loop_tag: bool = True,
    ) -> ForwardPlan:
        warnings: list[str] = []
        errors: list[str] = []
        blocked_reason = ""
        requires_declassify = False
        degraded_from: str | None = None
        truncated = False

        adapter = self.get_adapter(dst_link_id)
        if adapter is None:
            return ForwardPlan(
                ok=False,
                src_envelope_id=envelope.id,
                dst_link_id=dst_link_id,
                dst_link_kind="",
                recipient=recipient or envelope.recipient,
                kind=envelope.kind,
                errors=[f"target adapter {dst_link_id!r} not found or unavailable"],
                blocked_reason="adapter_unavailable",
            )

        dst_kind_name = adapter.kind or ""
        try:
            health = adapter.health()
            if isinstance(health, dict) and (
                health.get("ok") is False or health.get("ready") is False
            ):
                errors.append(
                    f"target adapter {dst_link_id!r} is not ready: {health.get('error', '')}".strip()
                )
                blocked_reason = blocked_reason or "adapter_not_ready"
        except Exception as exc:
            errors.append(f"target adapter health check failed: {exc}")
            blocked_reason = blocked_reason or "adapter_not_ready"

        caps = adapter.capabilities()
        norm_recipient = normalize_address(dst_kind_name, recipient or envelope.recipient)

        # Loop tag and hop ceiling.
        origin8, cur_hop = parse_loop_tag(envelope.loop_tag, envelope.text)
        if not origin8:
            origin8 = make_origin_tag(envelope.id)
        next_hop = cur_hop + 1
        effective_max_hops = min(max(1, int(max_hops)), MAX_RELAY_HOPS_LIMIT)
        next_tag = f"hl:{origin8}:{next_hop}"
        if next_hop > effective_max_hops:
            errors.append(
                f"hop count {next_hop} exceeds max_hops {effective_max_hops}"
            )
            blocked_reason = blocked_reason or "max_hops_exceeded"

        # Part-97 regulatory guardrail.
        if caps.regulatory_domain == RegulatoryDomain.AMATEUR_PART97:
            if _is_raw_encrypted(envelope):
                errors.append(
                    "raw encrypted payloads are hard-blocked on amateur Part-97 links"
                )
                blocked_reason = "part97_raw_encrypted"
            elif _is_source_encryption_active(envelope, self.get_adapter):
                if not confirm_declassify_to_amateur:
                    errors.append(
                        "forwarding from an encrypted-active link to Part-97 requires "
                        "explicit confirm_declassify_to_amateur=True"
                    )
                    blocked_reason = blocked_reason or "part97_declassify_required"
                    requires_declassify = True
                else:
                    warnings.append(
                        "plaintext originated on an encryption-active link and is "
                        "being declassified onto an amateur Part-97 link"
                    )

        # Kind compatibility and safe position -> text formatting.
        target_kind = envelope.kind
        candidate_text = _strip_loop_prefix(envelope.text)
        if target_kind not in caps.kinds:
            if (
                target_kind == EnvelopeKind.POSITION
                and EnvelopeKind.TEXT in caps.kinds
            ):
                candidate_text = _format_position_text(envelope)
                degraded_from = EnvelopeKind.POSITION.value
                target_kind = EnvelopeKind.TEXT
                warnings.append(
                    f"converted position envelope to text for {dst_link_id!r}"
                )
            else:
                errors.append(
                    f"target link {dst_link_id!r} does not support kind {target_kind.value!r}"
                )
                blocked_reason = blocked_reason or "incompatible_kind"

        # Artifact existence and max_file_bytes budget.
        artifact_id = envelope.artifact_id
        if artifact_id is not None:
            art = self.store.get_artifact(artifact_id)
            if art is None or not self.store.artifact_store.exists(art.rel_path):
                errors.append(f"artifact {artifact_id!r} is missing from storage")
                blocked_reason = blocked_reason or "artifact_missing"
            elif caps.max_file_bytes is not None and art.size_bytes > caps.max_file_bytes:
                errors.append(
                    f"artifact size {art.size_bytes} exceeds max_file_bytes {caps.max_file_bytes}"
                )
                blocked_reason = blocked_reason or "artifact_too_large"
        elif target_kind in (EnvelopeKind.FILE, EnvelopeKind.IMAGE, EnvelopeKind.VOICE):
            errors.append(
                f"kind {target_kind.value!r} requires an attached artifact"
            )
            blocked_reason = blocked_reason or "artifact_missing"

        # UTF-8 text budget with loop-tag reservation.
        prefix = f"[{next_tag}] " if include_loop_tag else ""
        if target_kind in (EnvelopeKind.FILE, EnvelopeKind.IMAGE, EnvelopeKind.VOICE) and not candidate_text:
            full_text = ""
        elif candidate_text or prefix:
            full_text = f"{prefix}{candidate_text}"
        else:
            full_text = ""

        byte_len = len(full_text.encode("utf-8"))
        if full_text and caps.max_text_bytes is not None and byte_len > caps.max_text_bytes:
            prefix_bytes = len(prefix.encode("utf-8"))
            body_budget = caps.max_text_bytes - prefix_bytes
            if body_budget <= 0:
                errors.append(
                    f"loop tag ({prefix_bytes} bytes) leaves no space within "
                    f"max_text_bytes={caps.max_text_bytes}"
                )
                blocked_reason = blocked_reason or "text_too_large"
            elif truncate_text:
                clipped_body, was_trunc = _truncate_utf8(candidate_text, body_budget)
                full_text = f"{prefix}{clipped_body}"
                byte_len = len(full_text.encode("utf-8"))
                truncated = was_trunc
                if was_trunc:
                    warnings.append(
                        f"truncated text to {byte_len} UTF-8 bytes "
                        f"(limit {caps.max_text_bytes}, loop tag reserved)"
                    )
            else:
                errors.append(
                    f"text length {byte_len} UTF-8 bytes exceeds "
                    f"max_text_bytes={caps.max_text_bytes} (loop tag reserved)"
                )
                blocked_reason = blocked_reason or "text_too_large"

        return ForwardPlan(
            ok=len(errors) == 0,
            src_envelope_id=envelope.id,
            dst_link_id=dst_link_id,
            dst_link_kind=dst_kind_name,
            recipient=norm_recipient,
            kind=target_kind,
            text=full_text,
            artifact_id=artifact_id,
            mode=mode,
            loop_tag=next_tag,
            hop_count=next_hop,
            warnings=warnings,
            errors=errors,
            blocked_reason=blocked_reason,
            truncated=truncated,
            byte_len=byte_len,
            max_text_bytes=caps.max_text_bytes,
            degraded_from_kind=degraded_from,
            requires_declassify_confirm=requires_declassify,
        )


class _TokenBucket:
    def __init__(self, rate_per_min: int) -> None:
        self.rate_per_min = max(0, int(rate_per_min))
        self.capacity = float(max(1, self.rate_per_min))
        self.tokens = self.capacity if self.rate_per_min > 0 else 0.0
        self.last_refill = time.monotonic()

    def reconfigure(self, rate_per_min: int) -> None:
        rate = max(0, int(rate_per_min))
        if rate != self.rate_per_min:
            self.rate_per_min = rate
            self.capacity = float(max(1, rate))
            self.tokens = min(self.tokens, self.capacity) if rate > 0 else 0.0

    def take(self) -> bool:
        if self.rate_per_min <= 0:
            return False
        now = time.monotonic()
        elapsed = max(0.0, now - self.last_refill)
        self.last_refill = now
        self.tokens = min(
            self.capacity,
            self.tokens + elapsed * (self.rate_per_min / 60.0),
        )
        if self.tokens >= 1.0:
            self.tokens -= 1.0
            return True
        return False


class RelayEngine:
    """Six-stage rule-based cross-link relay engine subscribed to envelope.rx."""

    def __init__(
        self,
        store: Store,
        bus: EventBus,
        planner: ForwardPlanner,
        send_fn: Callable[[ForwardPlan, Envelope, RelayRule], Any],
        *,
        dedup_ttl_s: float = DEFAULT_DEDUP_TTL_S,
    ) -> None:
        self.store = store
        self.bus = bus
        self.planner = planner
        self.send_fn = send_fn
        self.dedup_ttl_s = float(dedup_ttl_s)
        self._buckets: dict[str, _TokenBucket] = {}
        self._bucket_lock = threading.Lock()
        self._sub_id: str | None = None

    def start(self) -> None:
        if self._sub_id is not None:
            return
        self._sub_id = self.bus.subscribe(("envelope.rx",), self._on_bus_event, executor=True)

    def stop(self) -> None:
        if self._sub_id is not None:
            self.bus.unsubscribe(self._sub_id)
            self._sub_id = None

    def _on_bus_event(self, event: BusEvent) -> None:
        env = event.payload.get("envelope")
        if isinstance(env, Envelope):
            envelope = env
        elif isinstance(env, dict) and env.get("id"):
            envelope = self.store.get_envelope(str(env["id"]))
        elif event.payload.get("envelope_id"):
            envelope = self.store.get_envelope(str(event.payload["envelope_id"]))
        else:
            return
        if envelope is None or envelope.direction != Direction.RX:
            return
        self.process_envelope(envelope)

    def _take_token(self, rule: RelayRule) -> bool:
        with self._bucket_lock:
            bucket = self._buckets.get(rule.id)
            if bucket is None:
                bucket = _TokenBucket(rule.rate_limit_per_min)
                self._buckets[rule.id] = bucket
            else:
                bucket.reconfigure(rule.rate_limit_per_min)
            return bucket.take()

    def _block(
        self,
        rule: RelayRule,
        envelope: Envelope,
        reason: str,
        *,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        audit = self.store.log_relay_audit(
            rule_id=rule.id,
            src_envelope_id=envelope.id,
            src_link_id=envelope.link_id,
            dst_link_id=rule.dst_link_id,
            action="blocked",
            reason=reason,
            meta=meta,
        )
        self.bus.publish(
            "relay.blocked",
            {
                "audit_id": audit["id"],
                "rule_id": rule.id,
                "rule_name": rule.name,
                "src_envelope_id": envelope.id,
                "src_link_id": envelope.link_id,
                "dst_link_id": rule.dst_link_id,
                "reason": reason,
                "meta": dict(meta or {}),
            },
            source="relay",
        )
        return audit

    @staticmethod
    def _matches_rule_filters(rule: RelayRule, envelope: Envelope) -> bool:
        if rule.src_link_id and envelope.link_id != rule.src_link_id:
            return False
        if rule.src_link_kind and envelope.link_kind.lower() != rule.src_link_kind.lower():
            return False
        if rule.kinds and envelope.kind.value not in rule.kinds:
            return False
        if rule.sender_allowlist:
            norm_sender = normalize_address(envelope.link_kind, envelope.sender)
            allowed = {
                normalize_address(envelope.link_kind, s) for s in rule.sender_allowlist
            }
            if norm_sender not in allowed:
                return False
        if rule.text_regex:
            try:
                if re.search(rule.text_regex, _strip_loop_prefix(envelope.text)) is None:
                    return False
            except re.error:
                logger.warning("invalid relay regex on rule %s: %r", rule.id, rule.text_regex)
                return False
        return True

    def process_envelope(self, envelope: Envelope) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        rules = self.store.list_relay_rules(enabled_only=True)
        for rule in rules:
            outcome = self._apply_rule(rule, envelope)
            if outcome is not None:
                results.append(outcome)
        return results

    def _apply_rule(self, rule: RelayRule, envelope: Envelope) -> dict[str, Any] | None:
        # Stage 1: rule match & self-loop block.
        if not self._matches_rule_filters(rule, envelope):
            return None
        if not rule.dst_link_id:
            return self._block(rule, envelope, "missing_dst_link")
        if envelope.link_id == rule.dst_link_id:
            return self._block(rule, envelope, "self_loop")
        if envelope.raw_meta.get("relayed_by_rule_id") == rule.id:
            return self._block(rule, envelope, "self_loop")

        # Stage 2: hard Part-97 gate.
        dst_adapter = self.planner.get_adapter(rule.dst_link_id)
        if dst_adapter is not None:
            dst_caps = dst_adapter.capabilities()
            if dst_caps.regulatory_domain == RegulatoryDomain.AMATEUR_PART97:
                if _is_raw_encrypted(envelope):
                    return self._block(rule, envelope, "part97_raw_encrypted")
                if (
                    _is_source_encryption_active(envelope, self.planner.get_adapter)
                    and not rule.allow_encrypted_to_amateur
                ):
                    return self._block(rule, envelope, "part97_declassify_required")

        # Stage 3: max_hops cap (<= 3, default 1).
        origin8, cur_hop = parse_loop_tag(envelope.loop_tag, envelope.text)
        effective_max_hops = min(max(1, int(rule.max_hops)), MAX_RELAY_HOPS_LIMIT)
        if cur_hop + 1 > effective_max_hops:
            return self._block(
                rule,
                envelope,
                "max_hops_exceeded",
                meta={"hop": cur_hop + 1, "max_hops": effective_max_hops},
            )

        # Stage 4: compute dedup keys (committed only after plan and rate-limit
        # pass so transiently blocked or rate-limited messages do not poison
        # relay_dedup).
        eff_origin = origin8 or make_origin_tag(envelope.id)
        orig_key = f"{rule.id}:orig:{eff_origin}"
        body_norm = " ".join(_strip_loop_prefix(envelope.text).split()).lower()
        body_sig = f"{envelope.kind.value}:{envelope.artifact_id or ''}:{body_norm}"
        body_hash = hashlib.sha256(body_sig.encode("utf-8")).hexdigest()[:16]
        body_key = f"{rule.id}:body:{body_hash}"

        # Stage 5: ForwardPlanner.plan().
        plan = self.planner.plan(
            envelope,
            rule.dst_link_id,
            recipient=rule.recipient_override or envelope.recipient,
            truncate_text=rule.truncate_text,
            confirm_declassify_to_amateur=rule.allow_encrypted_to_amateur,
            max_hops=effective_max_hops,
        )
        if not plan.ok:
            return self._block(
                rule,
                envelope,
                plan.blocked_reason or "plan_failed",
                meta={"errors": plan.errors, "warnings": plan.warnings},
            )

        # Stage 6: read-only dedup check before consuming a rate-limit token.
        now_ts = time.time()
        if self.store.is_deduped(orig_key, now=now_ts):
            return self._block(rule, envelope, "duplicate_orig", meta={"origin": eff_origin})
        if self.store.is_deduped(body_key, now=now_ts):
            return self._block(rule, envelope, "duplicate_body", meta={"body_hash": body_hash})

        # Per-rule token-bucket rate limiter.
        if not self._take_token(rule):
            return self._block(
                rule,
                envelope,
                "rate_limited",
                meta={"rate_limit_per_min": rule.rate_limit_per_min},
            )

        # Commit persistent relay_dedup entries now that plan and rate limit passed.
        orig_fresh = self.store.check_and_mark_dedup(
            orig_key, rule.id, envelope.id, ttl_s=self.dedup_ttl_s
        )
        if not orig_fresh:
            return self._block(rule, envelope, "duplicate_orig", meta={"origin": eff_origin})
        body_fresh = self.store.check_and_mark_dedup(
            body_key, rule.id, envelope.id, ttl_s=self.dedup_ttl_s
        )
        if not body_fresh:
            return self._block(rule, envelope, "duplicate_body", meta={"body_hash": body_hash})

        try:
            send_outcome = self.send_fn(plan, envelope, rule)
        except Exception as exc:
            logger.exception("relay send_fn failed for rule %s envelope %s", rule.id, envelope.id)
            return self._block(rule, envelope, "send_error", meta={"error": str(exc)})

        dst_env_id: str | None = None
        if isinstance(send_outcome, Envelope):
            dst_env_id = send_outcome.id
        elif isinstance(send_outcome, dict):
            val = send_outcome.get("id") or send_outcome.get("envelope_id")
            dst_env_id = str(val) if val else None
        elif isinstance(send_outcome, str) and send_outcome:
            dst_env_id = send_outcome

        audit = self.store.log_relay_audit(
            rule_id=rule.id,
            src_envelope_id=envelope.id,
            dst_envelope_id=dst_env_id,
            src_link_id=envelope.link_id,
            dst_link_id=rule.dst_link_id,
            action="forwarded",
            reason="",
            meta={
                "hop_count": plan.hop_count,
                "loop_tag": plan.loop_tag,
                "truncated": plan.truncated,
                "warnings": plan.warnings,
            },
        )
        self.bus.publish(
            "relay.forwarded",
            {
                "audit_id": audit["id"],
                "rule_id": rule.id,
                "rule_name": rule.name,
                "src_envelope_id": envelope.id,
                "dst_envelope_id": dst_env_id,
                "src_link_id": envelope.link_id,
                "dst_link_id": rule.dst_link_id,
                "loop_tag": plan.loop_tag,
                "hop_count": plan.hop_count,
                "warnings": list(plan.warnings),
            },
            source="relay",
        )
        return audit

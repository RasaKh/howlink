"""Configuration loading, defaults, and validation for HOWLINK."""

from __future__ import annotations

import json
import shlex
import tomllib
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


class ConfigError(ValueError):
    """Base error raised for invalid or unreadable HOWLINK configuration."""


class ConfigValidationError(ConfigError):
    """Raised when configuration values fail schema or safety validation."""


ALLOWED_CAT_BACKENDS = frozenset({"none", "rigctld", "serial", "vox", "mock"})
ALLOWED_PTT_MODES = frozenset(
    {"none", "rigctld", "serial_rts", "serial_dtr", "vox", "gpio", "mock"}
)
ALLOWED_DAEMON_URL_SCHEMES = frozenset(
    {"http", "https", "tcp", "udp", "ws", "wss", "unix"}
)
ALLOWED_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})

# External daemon endpoints and commands must only come from config files or CLI
# arguments, never from runtime Web UI or API requests.
EXTERNAL_DAEMON_FIELDS = frozenset(
    {
        "daemon_url",
        "daemon_host",
        "daemon_port",
        "daemon_command",
        "rigctld_host",
        "rigctld_port",
        "serial_port",
    }
)


def _require_str(value: Any, field_name: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise ConfigValidationError(f"{field_name} must be a string")
    stripped = value.strip()
    if not allow_empty and not stripped:
        raise ConfigValidationError(f"{field_name} must not be empty")
    return stripped


def _require_bool(value: Any, field_name: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigValidationError(f"{field_name} must be a boolean")
    return value


def _require_int(
    value: Any,
    field_name: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigValidationError(f"{field_name} must be an integer")
    if minimum is not None and value < minimum:
        raise ConfigValidationError(f"{field_name} must be >= {minimum}")
    if maximum is not None and value > maximum:
        raise ConfigValidationError(f"{field_name} must be <= {maximum}")
    return value


def _require_float(
    value: Any,
    field_name: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigValidationError(f"{field_name} must be a number")
    result = float(value)
    if minimum is not None and result < minimum:
        raise ConfigValidationError(f"{field_name} must be >= {minimum}")
    if maximum is not None and result > maximum:
        raise ConfigValidationError(f"{field_name} must be <= {maximum}")
    return result


def _require_port(value: Any, field_name: str) -> int:
    return _require_int(value, field_name, minimum=1, maximum=65535)


def _normalize_command(value: Any, field_name: str) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        parts = shlex.split(value)
    elif isinstance(value, list):
        parts = []
        for idx, item in enumerate(value):
            parts.append(_require_str(item, f"{field_name}[{idx}]"))
    else:
        raise ConfigValidationError(
            f"{field_name} must be a list of strings or a command string"
        )
    if any(not part for part in parts):
        raise ConfigValidationError(f"{field_name} must not contain empty arguments")
    return parts


def _validate_daemon_url(url: str, field_name: str) -> str:
    cleaned = _require_str(url, field_name, allow_empty=True)
    if not cleaned:
        return ""
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() not in ALLOWED_DAEMON_URL_SCHEMES:
        allowed = ", ".join(sorted(ALLOWED_DAEMON_URL_SCHEMES))
        raise ConfigValidationError(
            f"{field_name} scheme '{parsed.scheme}' is not allowed (expected: {allowed})"
        )
    if parsed.scheme.lower() == "unix":
        if not parsed.path:
            raise ConfigValidationError(f"{field_name} unix URL must include a socket path")
    elif not parsed.netloc:
        raise ConfigValidationError(f"{field_name} must include a host[:port]")
    return cleaned


@dataclass
class StationConfig:
    """Station identity and location metadata."""

    callsign: str = "N0CALL"
    ssid: int = 0
    grid: str = ""
    latitude: float | None = None
    longitude: float | None = None
    beacon_comment: str = ""
    licensed: bool = False

    def validate(self) -> None:
        self.callsign = _require_str(self.callsign, "station.callsign").upper()
        self.ssid = _require_int(self.ssid, "station.ssid", minimum=0, maximum=15)
        self.grid = _require_str(self.grid, "station.grid", allow_empty=True).upper()
        if self.latitude is not None:
            self.latitude = _require_float(
                self.latitude, "station.latitude", minimum=-90.0, maximum=90.0
            )
        if self.longitude is not None:
            self.longitude = _require_float(
                self.longitude, "station.longitude", minimum=-180.0, maximum=180.0
            )
        self.beacon_comment = _require_str(
            self.beacon_comment, "station.beacon_comment", allow_empty=True
        )
        self.licensed = _require_bool(self.licensed, "station.licensed")


@dataclass
class WebConfig:
    """Local web UI and API server settings."""

    host: str = "127.0.0.1"
    port: int = 8080
    debug: bool = False
    secret_key: str = ""
    cors_origins: list[str] = field(default_factory=list)

    def validate(self) -> None:
        self.host = _require_str(self.host, "web.host")
        self.port = _require_port(self.port, "web.port")
        self.debug = _require_bool(self.debug, "web.debug")
        if not isinstance(self.secret_key, str):
            raise ConfigValidationError("web.secret_key must be a string")
        if not isinstance(self.cors_origins, list):
            raise ConfigValidationError("web.cors_origins must be a list of strings")
        self.cors_origins = [
            _require_str(origin, f"web.cors_origins[{idx}]")
            for idx, origin in enumerate(self.cors_origins)
        ]


@dataclass
class RigConfig:
    """Radio transceiver CAT, PTT, and audio interface configuration."""

    id: str = "rig0"
    name: str = ""
    cat_backend: str = "none"
    rigctld_host: str = "127.0.0.1"
    rigctld_port: int = 4532
    ptt_mode: str = "none"
    serial_port: str = ""
    baud_rate: int = 9600
    audio_in: str = ""
    audio_out: str = ""
    sample_rate: int = 48000
    tx_delay_ms: int = 150
    tx_tail_ms: int = 50
    enabled: bool = True

    def validate(self) -> None:
        self.id = _require_str(self.id, "rig.id")
        self.name = _require_str(self.name, f"rigs.{self.id}.name", allow_empty=True)
        if not self.name:
            self.name = self.id
        self.cat_backend = _require_str(
            self.cat_backend, f"rigs.{self.id}.cat_backend"
        ).lower()
        if self.cat_backend not in ALLOWED_CAT_BACKENDS:
            allowed = ", ".join(sorted(ALLOWED_CAT_BACKENDS))
            raise ConfigValidationError(
                f"rigs.{self.id}.cat_backend '{self.cat_backend}' invalid (expected: {allowed})"
            )
        self.rigctld_host = _require_str(
            self.rigctld_host, f"rigs.{self.id}.rigctld_host"
        )
        self.rigctld_port = _require_port(
            self.rigctld_port, f"rigs.{self.id}.rigctld_port"
        )
        self.ptt_mode = _require_str(
            self.ptt_mode, f"rigs.{self.id}.ptt_mode"
        ).lower()
        if self.ptt_mode not in ALLOWED_PTT_MODES:
            allowed = ", ".join(sorted(ALLOWED_PTT_MODES))
            raise ConfigValidationError(
                f"rigs.{self.id}.ptt_mode '{self.ptt_mode}' invalid (expected: {allowed})"
            )
        self.serial_port = _require_str(
            self.serial_port, f"rigs.{self.id}.serial_port", allow_empty=True
        )
        self.baud_rate = _require_int(
            self.baud_rate, f"rigs.{self.id}.baud_rate", minimum=1
        )
        self.audio_in = _require_str(
            self.audio_in, f"rigs.{self.id}.audio_in", allow_empty=True
        )
        self.audio_out = _require_str(
            self.audio_out, f"rigs.{self.id}.audio_out", allow_empty=True
        )
        self.sample_rate = _require_int(
            self.sample_rate, f"rigs.{self.id}.sample_rate", minimum=8000
        )
        self.tx_delay_ms = _require_int(
            self.tx_delay_ms, f"rigs.{self.id}.tx_delay_ms", minimum=0
        )
        self.tx_tail_ms = _require_int(
            self.tx_tail_ms, f"rigs.{self.id}.tx_tail_ms", minimum=0
        )
        self.enabled = _require_bool(self.enabled, f"rigs.{self.id}.enabled")


@dataclass
class PresetConfig:
    """Reusable operating band, frequency, mode, and adapter preset."""

    id: str = ""
    name: str = ""
    adapter: str = ""
    rig: str = ""
    frequency_hz: int | None = None
    mode: str = ""
    bandwidth_hz: int | None = None
    description: str = ""
    settings: dict[str, Any] = field(default_factory=dict)

    def validate(self) -> None:
        self.id = _require_str(self.id, "preset.id")
        self.name = _require_str(
            self.name, f"presets.{self.id}.name", allow_empty=True
        )
        if not self.name:
            self.name = self.id
        self.adapter = _require_str(
            self.adapter, f"presets.{self.id}.adapter", allow_empty=True
        ).lower()
        self.rig = _require_str(
            self.rig, f"presets.{self.id}.rig", allow_empty=True
        )
        if self.frequency_hz is not None:
            self.frequency_hz = _require_int(
                self.frequency_hz, f"presets.{self.id}.frequency_hz", minimum=1
            )
        self.mode = _require_str(
            self.mode, f"presets.{self.id}.mode", allow_empty=True
        ).upper()
        if self.bandwidth_hz is not None:
            self.bandwidth_hz = _require_int(
                self.bandwidth_hz, f"presets.{self.id}.bandwidth_hz", minimum=1
            )
        self.description = _require_str(
            self.description, f"presets.{self.id}.description", allow_empty=True
        )
        if not isinstance(self.settings, dict):
            raise ConfigValidationError(f"presets.{self.id}.settings must be a mapping")


@dataclass
class LinkConfig:
    """Adapter link configuration connecting a protocol/modem to a rig or daemon."""

    id: str = ""
    adapter: str = ""
    rig: str = ""
    preset: str = ""
    enabled: bool = True
    auto_start: bool = False
    frequency_hz: int | None = None
    mode: str = ""
    # External daemon settings: strictly populated from config files or CLI.
    daemon_url: str = ""
    daemon_host: str = ""
    daemon_port: int | None = None
    daemon_command: list[str] = field(default_factory=list)
    settings: dict[str, Any] = field(default_factory=dict)

    def validate(self) -> None:
        self.id = _require_str(self.id, "link.id")
        self.adapter = _require_str(
            self.adapter, f"links.{self.id}.adapter"
        ).lower()
        self.rig = _require_str(self.rig, f"links.{self.id}.rig", allow_empty=True)
        self.preset = _require_str(
            self.preset, f"links.{self.id}.preset", allow_empty=True
        )
        self.enabled = _require_bool(self.enabled, f"links.{self.id}.enabled")
        self.auto_start = _require_bool(
            self.auto_start, f"links.{self.id}.auto_start"
        )
        if self.frequency_hz is not None:
            self.frequency_hz = _require_int(
                self.frequency_hz, f"links.{self.id}.frequency_hz", minimum=1
            )
        self.mode = _require_str(
            self.mode, f"links.{self.id}.mode", allow_empty=True
        ).upper()
        self.daemon_url = _validate_daemon_url(
            self.daemon_url, f"links.{self.id}.daemon_url"
        )
        self.daemon_host = _require_str(
            self.daemon_host, f"links.{self.id}.daemon_host", allow_empty=True
        )
        if self.daemon_port is not None:
            self.daemon_port = _require_port(
                self.daemon_port, f"links.{self.id}.daemon_port"
            )
        self.daemon_command = _normalize_command(
            self.daemon_command, f"links.{self.id}.daemon_command"
        )
        if not isinstance(self.settings, dict):
            raise ConfigValidationError(f"links.{self.id}.settings must be a mapping")


@dataclass
class RelayRuleConfig:
    """Single cross-link message relay rule."""

    name: str = ""
    source: str = ""
    target: str = ""
    enabled: bool = False
    require_callsign: bool = True
    strip_encryption: bool = False

    def validate(self) -> None:
        self.name = _require_str(self.name, "relay.rules[].name")
        self.source = _require_str(self.source, f"relay.rules[{self.name}].source")
        self.target = _require_str(self.target, f"relay.rules[{self.name}].target")
        if self.source == self.target:
            raise ConfigValidationError(
                f"relay.rules[{self.name}] source and target must differ"
            )
        self.enabled = _require_bool(self.enabled, f"relay.rules[{self.name}].enabled")
        self.require_callsign = _require_bool(
            self.require_callsign, f"relay.rules[{self.name}].require_callsign"
        )
        self.strip_encryption = _require_bool(
            self.strip_encryption, f"relay.rules[{self.name}].strip_encryption"
        )


@dataclass
class RelayConfig:
    """Cross-link relay policy settings."""

    enabled: bool = False
    allow_encrypted_to_amateur: bool = False
    rules: list[RelayRuleConfig] = field(default_factory=list)

    def validate(self) -> None:
        self.enabled = _require_bool(self.enabled, "relay.enabled")
        self.allow_encrypted_to_amateur = _require_bool(
            self.allow_encrypted_to_amateur, "relay.allow_encrypted_to_amateur"
        )
        if not isinstance(self.rules, list):
            raise ConfigValidationError("relay.rules must be a list")
        for rule in self.rules:
            if not isinstance(rule, RelayRuleConfig):
                raise ConfigValidationError("relay.rules entries must be RelayRuleConfig")
            rule.validate()


@dataclass
class HowlinkConfig:
    """Top-level HOWLINK configuration."""

    station: StationConfig = field(default_factory=StationConfig)
    web: WebConfig = field(default_factory=WebConfig)
    rigs: dict[str, RigConfig] = field(default_factory=dict)
    presets: dict[str, PresetConfig] = field(default_factory=dict)
    links: dict[str, LinkConfig] = field(default_factory=dict)
    relay: RelayConfig = field(default_factory=RelayConfig)
    data_dir: str = "./data"
    db_path: str = "./data/howlink.db"
    log_level: str = "INFO"
    sandbox: bool = False
    config_path: str | None = None

    def validate(self) -> None:
        self.data_dir = _require_str(self.data_dir, "data_dir")
        self.db_path = _require_str(self.db_path, "db_path")
        self.log_level = _require_str(self.log_level, "log_level").upper()
        if self.log_level not in ALLOWED_LOG_LEVELS:
            allowed = ", ".join(sorted(ALLOWED_LOG_LEVELS))
            raise ConfigValidationError(
                f"log_level '{self.log_level}' invalid (expected: {allowed})"
            )
        self.sandbox = _require_bool(self.sandbox, "sandbox")

        self.station.validate()
        self.web.validate()
        self.relay.validate()

        for rig_id, rig in self.rigs.items():
            if not rig.id:
                rig.id = rig_id
            elif rig.id != rig_id:
                raise ConfigValidationError(
                    f"rigs key '{rig_id}' does not match rig.id '{rig.id}'"
                )
            rig.validate()

        for preset_id, preset in self.presets.items():
            if not preset.id:
                preset.id = preset_id
            elif preset.id != preset_id:
                raise ConfigValidationError(
                    f"presets key '{preset_id}' does not match preset.id '{preset.id}'"
                )
            preset.validate()
            if preset.rig and preset.rig not in self.rigs:
                raise ConfigValidationError(
                    f"presets.{preset_id}.rig references unknown rig '{preset.rig}'"
                )

        for link_id, link in self.links.items():
            if not link.id:
                link.id = link_id
            elif link.id != link_id:
                raise ConfigValidationError(
                    f"links key '{link_id}' does not match link.id '{link.id}'"
                )
            link.validate()
            if link.rig and link.rig not in self.rigs:
                raise ConfigValidationError(
                    f"links.{link_id}.rig references unknown rig '{link.rig}'"
                )
            if link.preset and link.preset not in self.presets:
                raise ConfigValidationError(
                    f"links.{link_id}.preset references unknown preset '{link.preset}'"
                )

        for rule in self.relay.rules:
            if rule.enabled:
                if rule.source not in self.links:
                    raise ConfigValidationError(
                        f"relay.rules[{rule.name}].source references unknown link '{rule.source}'"
                    )
                if rule.target not in self.links:
                    raise ConfigValidationError(
                        f"relay.rules[{rule.name}].target references unknown link '{rule.target}'"
                    )

    def to_dict(self, *, redact_secrets: bool = True) -> dict[str, Any]:
        """Serialize configuration to a plain dictionary."""
        data = asdict(self)
        if redact_secrets and data["web"].get("secret_key"):
            data["web"]["secret_key"] = "***"
        return data


def assert_no_runtime_daemon_override(payload: Mapping[str, Any]) -> None:
    """Reject runtime/API updates attempting to alter external daemon or relay policy settings."""
    if not isinstance(payload, Mapping):
        raise ConfigValidationError("Runtime update payload must be a mapping")
    for key, value in payload.items():
        if key in EXTERNAL_DAEMON_FIELDS or key == "allow_encrypted_to_amateur":
            raise ConfigValidationError(
                f"Field '{key}' is strictly config/CLI-only and cannot be changed at runtime"
            )
        if isinstance(value, Mapping):
            assert_no_runtime_daemon_override(value)
        elif isinstance(value, list):
            for item in value:
                if isinstance(item, Mapping):
                    assert_no_runtime_daemon_override(item)


def apply_cli_overrides(
    config: HowlinkConfig,
    *,
    host: str | None = None,
    port: int | None = None,
    data_dir: str | None = None,
    db_path: str | None = None,
    log_level: str | None = None,
    sandbox: bool | None = None,
) -> HowlinkConfig:
    """Apply explicit CLI flag overrides onto a loaded HowlinkConfig and revalidate."""
    if host is not None:
        config.web.host = host
    if port is not None:
        config.web.port = port
    if data_dir is not None:
        config.data_dir = data_dir
    if db_path is not None:
        config.db_path = db_path
    if log_level is not None:
        config.log_level = log_level
    if sandbox is not None:
        config.sandbox = sandbox
    config.validate()
    return config


def _parse_section_dict(
    raw: Any,
    section_name: str,
    cls: type[Any],
    *,
    extra_to_settings: bool = False,
) -> dict[str, Any]:
    if raw is None:
        return {}
    entries: dict[str, Mapping[str, Any]] = {}
    if isinstance(raw, Mapping):
        for key, val in raw.items():
            if not isinstance(val, Mapping):
                raise ConfigValidationError(f"{section_name}.{key} must be a mapping")
            entries[str(key)] = val
    elif isinstance(raw, list):
        for idx, val in enumerate(raw):
            if not isinstance(val, Mapping):
                raise ConfigValidationError(
                    f"{section_name}[{idx}] must be a mapping"
                )
            item_id = val.get("id")
            if not isinstance(item_id, str) or not item_id.strip():
                raise ConfigValidationError(
                    f"{section_name}[{idx}].id must be a non-empty string"
                )
            entries[item_id.strip()] = val
    else:
        raise ConfigValidationError(f"{section_name} must be a table or list of tables")

    known_fields = set(cls.__dataclass_fields__)
    parsed: dict[str, Any] = {}
    for item_id, values in entries.items():
        kwargs: dict[str, Any] = {}
        extra: dict[str, Any] = {}
        for k, v in values.items():
            if k in known_fields:
                kwargs[k] = v
            elif extra_to_settings:
                extra[k] = v
            else:
                raise ConfigValidationError(
                    f"Unknown field '{k}' in {section_name}.{item_id}"
                )
        if extra_to_settings:
            merged_settings = dict(kwargs.get("settings") or {})
            merged_settings.update(extra)
            kwargs["settings"] = merged_settings
        kwargs.setdefault("id", item_id)
        parsed[item_id] = cls(**kwargs)
    return parsed


def _parse_dataclass(raw: Any, section_name: str, cls: type[Any]) -> Any:
    if raw is None:
        return cls()
    if not isinstance(raw, Mapping):
        raise ConfigValidationError(f"{section_name} must be a mapping")
    known_fields = set(cls.__dataclass_fields__)
    unknown = set(raw) - known_fields
    if unknown:
        unknown_list = ", ".join(sorted(unknown))
        raise ConfigValidationError(
            f"Unknown field(s) in {section_name}: {unknown_list}"
        )
    return cls(**raw)


def _parse_relay(raw: Any) -> RelayConfig:
    if raw is None:
        return RelayConfig()
    if not isinstance(raw, Mapping):
        raise ConfigValidationError("relay must be a mapping")
    known = set(RelayConfig.__dataclass_fields__)
    unknown = set(raw) - known
    if unknown:
        raise ConfigValidationError(
            f"Unknown field(s) in relay: {', '.join(sorted(unknown))}"
        )
    raw_rules = raw.get("rules", [])
    if not isinstance(raw_rules, list):
        raise ConfigValidationError("relay.rules must be a list")
    rules = [_parse_dataclass(item, "relay.rules[]", RelayRuleConfig) for item in raw_rules]
    return RelayConfig(
        enabled=raw.get("enabled", False),
        allow_encrypted_to_amateur=raw.get("allow_encrypted_to_amateur", False),
        rules=rules,
    )


def parse_config(
    data: Mapping[str, Any], *, config_path: str | None = None
) -> HowlinkConfig:
    """Parse a raw dictionary (from TOML or JSON) into a validated HowlinkConfig."""
    if not isinstance(data, Mapping):
        raise ConfigValidationError("Configuration root must be a mapping")

    known_top = {
        "station",
        "web",
        "rigs",
        "presets",
        "links",
        "relay",
        "data_dir",
        "db_path",
        "log_level",
        "sandbox",
    }
    unknown = set(data) - known_top
    if unknown:
        raise ConfigValidationError(
            f"Unknown top-level configuration key(s): {', '.join(sorted(unknown))}"
        )

    cfg = HowlinkConfig(
        station=_parse_dataclass(data.get("station"), "station", StationConfig),
        web=_parse_dataclass(data.get("web"), "web", WebConfig),
        rigs=_parse_section_dict(data.get("rigs"), "rigs", RigConfig),
        presets=_parse_section_dict(
            data.get("presets"), "presets", PresetConfig, extra_to_settings=True
        ),
        links=_parse_section_dict(
            data.get("links"), "links", LinkConfig, extra_to_settings=True
        ),
        relay=_parse_relay(data.get("relay")),
        data_dir=data.get("data_dir", "./data"),
        db_path=data.get("db_path", "./data/howlink.db"),
        log_level=data.get("log_level", "INFO"),
        sandbox=data.get("sandbox", False),
        config_path=config_path,
    )
    cfg.validate()
    return cfg


def load_config(path: str | Path | None = None) -> HowlinkConfig:
    """Load and validate a HOWLINK configuration from a .toml or .json file.

    When ``path`` is None, returns a validated default ``HowlinkConfig``.
    """
    if path is None:
        cfg = HowlinkConfig()
        cfg.validate()
        return cfg

    cfg_path = Path(path)
    if not cfg_path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {cfg_path}")

    suffix = cfg_path.suffix.lower()
    if suffix == ".example" and len(cfg_path.suffixes) >= 2:
        suffix = cfg_path.suffixes[-2].lower()
    try:
        if suffix == ".toml":
            with cfg_path.open("rb") as fh:
                raw = tomllib.load(fh)
        elif suffix == ".json":
            with cfg_path.open("r", encoding="utf-8") as fh:
                raw = json.load(fh)
        else:
            raise ConfigError(
                f"Unsupported configuration format '{suffix}' (expected .toml or .json)"
            )
    except (tomllib.TOMLDecodeError, json.JSONDecodeError) as exc:
        raise ConfigError(f"Failed to parse {cfg_path}: {exc}") from exc

    return parse_config(raw, config_path=str(cfg_path))


__all__ = [
    "ALLOWED_CAT_BACKENDS",
    "ALLOWED_DAEMON_URL_SCHEMES",
    "ALLOWED_LOG_LEVELS",
    "ALLOWED_PTT_MODES",
    "ConfigError",
    "ConfigValidationError",
    "EXTERNAL_DAEMON_FIELDS",
    "HowlinkConfig",
    "LinkConfig",
    "PresetConfig",
    "RelayConfig",
    "RelayRuleConfig",
    "RigConfig",
    "StationConfig",
    "WebConfig",
    "apply_cli_overrides",
    "assert_no_runtime_daemon_override",
    "load_config",
    "parse_config",
]

"""Application configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def _float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        return float(raw.strip())
    except ValueError:
        return default


@dataclass(frozen=True)
class Settings:
    host: str = field(default_factory=lambda: os.getenv("HOST", "0.0.0.0"))
    port: int = field(default_factory=lambda: _int_env("PORT", 8000))
    log_level: str = field(default_factory=lambda: os.getenv("LOG_LEVEL", "INFO"))
    db_path: str = field(default_factory=lambda: os.getenv("DB_PATH", "tomato_live.db"))

    # Security & auth
    jwt_secret: str = field(
        default_factory=lambda: os.getenv(
            "JWT_SECRET", "tomato_live_dev_jwt_secret_change_in_prod"
        )
    )
    jwt_algorithm: str = "HS256"
    jwt_expire_hours: int = field(default_factory=lambda: _int_env("JWT_EXPIRE_HOURS", 24))
    webhook_secret: str = field(
        default_factory=lambda: os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
    )
    webhook_tolerance_seconds: int = field(
        default_factory=lambda: _int_env("WEBHOOK_TOLERANCE_SECONDS", 300)
    )

    # Eval hooks
    enable_eval_hooks: bool = field(
        default_factory=lambda: _bool_env("ENABLE_EVAL_HOOKS", True)
    )
    demo_dashboard_enabled: bool = field(
        default_factory=lambda: _bool_env("DEMO_DASHBOARD_ENABLED", True)
    )

    # Dispatch & location
    offer_timeout_seconds: float = field(
        default_factory=lambda: _float_env("OFFER_TIMEOUT_SECONDS", 30.0)
    )
    rider_offline_seconds: float = field(
        default_factory=lambda: _float_env("RIDER_OFFLINE_SECONDS", 60.0)
    )
    dispatch_workers: int = field(default_factory=lambda: _int_env("DISPATCH_WORKERS", 4))
    default_search_radius_km: float = field(
        default_factory=lambda: _float_env("DEFAULT_SEARCH_RADIUS_KM", 5.0)
    )
    max_search_radius_km: float = field(
        default_factory=lambda: _float_env("MAX_SEARCH_RADIUS_KM", 25.0)
    )
    default_rider_capacity: int = field(
        default_factory=lambda: _int_env("DEFAULT_RIDER_CAPACITY", 2)
    )
    location_flush_interval_seconds: float = field(
        default_factory=lambda: _float_env("LOCATION_FLUSH_INTERVAL_SECONDS", 1.0)
    )
    offline_reaper_interval_seconds: float = field(
        default_factory=lambda: _float_env("OFFLINE_REAPER_INTERVAL_SECONDS", 5.0)
    )
    offer_sweeper_interval_seconds: float = field(
        default_factory=lambda: _float_env("OFFER_SWEEPER_INTERVAL_SECONDS", 0.5)
    )

    # Batching & Surge
    batch_max_pickup_km: float = field(
        default_factory=lambda: _float_env("BATCH_MAX_PICKUP_KM", 1.8)
    )
    batch_max_detour_km: float = field(
        default_factory=lambda: _float_env("BATCH_MAX_DETOUR_KM", 3.0)
    )
    grid_cell_km: float = field(default_factory=lambda: _float_env("GRID_CELL_KM", 1.0))

    # Optional external integrations
    redis_url: str = field(default_factory=lambda: os.getenv("REDIS_URL", ""))
    gemini_api_key: str = field(default_factory=lambda: os.getenv("GEMINI_API_KEY", ""))
    gemini_model: str = field(
        default_factory=lambda: os.getenv("GEMINI_MODEL", "gemini-2.0-flash")
    )

    # Rate limiting (per minute per actor/IP)
    rate_limit_enabled: bool = field(
        default_factory=lambda: _bool_env("RATE_LIMIT_ENABLED", True)
    )
    rate_limit_requests_per_minute: int = field(
        default_factory=lambda: _int_env("RATE_LIMIT_REQUESTS_PER_MINUTE", 6000)
    )
    rate_limit_location_per_minute: int = field(
        default_factory=lambda: _int_env("RATE_LIMIT_LOCATION_PER_MINUTE", 12000)
    )
    rate_limit_support_per_minute: int = field(
        default_factory=lambda: _int_env("RATE_LIMIT_SUPPORT_PER_MINUTE", 120)
    )


def load_settings() -> Settings:
    return Settings()

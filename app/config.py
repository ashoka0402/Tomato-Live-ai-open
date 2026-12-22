from functools import lru_cache

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All configuration comes from environment variables (see .env.example)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    environment: str = "development"
    database_url: str = "postgresql://tomato:tomato@localhost:5432/tomato"
    redis_url: str = "redis://localhost:6379/0"
    db_pool_max: int = 15
    redis_max_connections: int = 30

    jwt_secret: str = "dev-only-jwt-secret-change-me-0123456789"
    jwt_ttl_hours: int = 24 * 7

    payment_webhook_secret: str = "whsec_dev_only"
    payment_signature_tolerance_seconds: int = 300

    eval_hooks_enabled: bool = False
    admin_email: str | None = None
    admin_password: str | None = None

    # Dispatch
    run_worker: bool = True
    dispatch_radius_km: float = 5.0
    surge_radius_km: float = 8.0
    offer_timeout_seconds: float = 30.0
    dispatch_retry_seconds: float = 3.0
    dispatch_concurrency: int = 16
    expired_offer_cooldown_seconds: float = 120.0
    sweep_interval_seconds: float = 5.0

    # Riders
    rider_offline_seconds: float = 60.0

    # Bonus: batching two orders on one route
    batching_enabled: bool = True
    batch_drop_radius_km: float = 1.5
    batch_max_extra_pickup_km: float = 1.0
    batch_max_existing_delay_seconds: int = 240
    batch_max_new_delay_seconds: int = 300

    # ETA model
    avg_speed_kmph: float = 18.0
    road_factor: float = 1.3
    prep_minutes: float = 15.0

    rate_limit_enabled: bool = True

    # AI support (any OpenAI-compatible API). Without a key, a grounded rules engine answers.
    llm_api_key: str | None = None
    llm_base_url: str = "https://api.openai.com/v1"
    llm_model: str = "gpt-4o-mini"
    llm_timeout_seconds: float = 20.0

    cors_origins: str = "*"

    @model_validator(mode="after")
    def production_secrets(self):
        if self.environment.lower() == "production":
            if len(self.jwt_secret) < 32 or self.jwt_secret.startswith(("dev-only", "change-me")):
                raise ValueError("Production requires a random JWT_SECRET of at least 32 characters")
            # The public evaluator's fixed key is allowed only on an isolated evaluation deployment.
            if (self.payment_webhook_secret in {"whsec_dev_only", "whsec_aiopen_r2_test", ""}
                    and not (self.eval_hooks_enabled and self.payment_webhook_secret == "whsec_aiopen_r2_test")):
                raise ValueError("Production requires a private PAYMENT_WEBHOOK_SECRET outside evaluation")
        return self



@lru_cache
def get_settings() -> Settings:
    return Settings()

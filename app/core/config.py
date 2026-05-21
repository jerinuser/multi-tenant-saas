from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Database
    database_url: str = "postgresql+asyncpg://batchuser:batchpass@localhost:5432/batchdb"
    sync_database_url: str = "postgresql+psycopg2://batchuser:batchpass@localhost:5432/batchdb"

    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # Celery
    celery_broker_url: str = "redis://localhost:6379/1"
    celery_result_backend: str = "redis://localhost:6379/2"

    # Third-party API
    third_party_api_url: str = "http://localhost:8080"
    third_party_api_key: str = "test-key"

    # Processing configuration
    chunk_size: int = 50          # items per chunk
    max_concurrency: int = 10     # max concurrent chunk tasks per batch
    max_item_retries: int = 5     # retries per item before permanent failure
    item_retry_base_delay: float = 1.0   # seconds
    item_retry_max_delay: float = 30.0   # seconds

    # Rate limiting defaults (per tenant, configurable)
    default_rate_limit_capacity: int = 100    # tokens
    default_rate_limit_refill_rate: float = 10.0  # tokens/second


@lru_cache
def get_settings() -> Settings:
    return Settings()
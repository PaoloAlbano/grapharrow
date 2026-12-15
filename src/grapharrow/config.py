"""Runtime settings for GraphArrow."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

DEFAULT_VARIABLE_LENGTH_HOPS = 10


class GraphArrowSettings(BaseSettings):
    """Project-wide settings loaded from environment variables when present."""

    model_config = SettingsConfigDict(
        env_prefix="GRAPHARROW_",
        env_file=".env",
        extra="ignore",
    )

    environment: str = Field(default="development")
    database_path: str | Path | None = Field(default=None)
    storage_backend: Literal["native", "delta"] = Field(default="native")
    storage_read_only: bool = Field(default=False)
    native_writer_lock_dir: Path | None = Field(default=None)
    delta_incremental_refresh_enabled: bool = Field(
        default=False,
        description="Use incremental replay when refreshing cached Delta snapshots.",
    )
    delta_managed_retention: bool = Field(default=False)
    delta_replica_id: str | None = Field(default=None, min_length=1, max_length=255)
    delta_checkpoint_interval: int | None = Field(
        default=None,
        ge=1,
        le=2**31 - 1,
        description="Commits between automatic checkpoints for new Delta databases.",
    )
    verify_checksums_on_verify: bool = Field(default=False)
    server_host: str = Field(default="127.0.0.1")
    server_port: int = Field(default=8000)
    rest_prefix: str = Field(default="/v1")
    server_auth_token: str | None = Field(default=None)
    request_metrics_enabled: bool = Field(default=False)
    request_metrics_token: str | None = Field(default=None, min_length=1)
    ana_enabled: bool = Field(default=True)
    ana_schema_entry: str = Field(default="overview")
    ana_session_route: str | None = Field(
        default=None,
        max_length=63,
        pattern=r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$",
        description="Optional DNS label identifying the HTTP replica that owns a workflow.",
    )
    ana_max_sessions: int = Field(default=128, gt=0)
    ana_session_idle_timeout_s: float = Field(default=1800, gt=0)
    ana_max_handles_per_session: int | None = Field(default=None, gt=0)
    ana_max_rows_per_session: int = Field(default=100_000, gt=0)
    ana_max_bytes_per_session: int = Field(default=64 * 1024 * 1024, gt=0)
    ana_max_total_bytes: int = Field(default=512 * 1024 * 1024, gt=0)
    ana_persistent_schema_cache_enabled: bool = Field(default=True)
    ana_edge_schema_cache_max_bytes: int = Field(default=1024 * 1024, ge=0)
    ana_node_lookup_cache_max_bytes: int = Field(
        default=16 * 1024 * 1024,
        ge=0,
        description="Retained ANA node lookup budget between workflows. Zero keeps active sharing.",
    )
    ana_native_lazy_edges_enabled: bool = Field(
        default=False,
        description="Defer Native ANA edge reads and scan adjacency for selective expand.",
    )
    ana_delta_lazy_edges_enabled: bool = Field(
        default=False,
        description="Defer Delta ANA edge reads and index range endpoints for selective expand.",
    )
    ana_read_cache_enabled: bool = Field(default=False)
    ana_read_cache_max_bytes_per_session: int = Field(default=4 * 1024 * 1024, ge=1024)
    ana_adjacency_index_max_bytes_per_session: int = Field(default=8 * 1024 * 1024, ge=0)
    cypher_max_concurrent_queries: int = Field(default=0, ge=0)
    cypher_max_variable_length_hops: int = Field(default=DEFAULT_VARIABLE_LENGTH_HOPS, ge=1, le=10)
    cypher_process_memory_limit_bytes: int | None = Field(
        default=None,
        gt=0,
        description="Optional process RSS ceiling for Cypher memory pressure checks.",
    )
    cypher_parse_cache_max_entries: int = Field(default=128, ge=0)
    cypher_parse_cache_max_source_bytes: int = Field(default=262144, ge=0)
    parquet_filter_pushdown_enabled: bool = Field(default=True)
    edge_parquet_range_size: int | None = Field(
        default=None,
        ge=0,
        le=2**63 - 1,
        description="Edge IDs per Parquet range for new databases and explicit compaction.",
    )
    snapshot_table_cache_max_bytes: int = Field(default=64 * 1024 * 1024, ge=0)
    property_index_max_bytes: int = Field(default=32 * 1024 * 1024, ge=0)
    adjacency_index_max_bytes: int = Field(default=32 * 1024 * 1024, ge=0)
    bolt_host: str = Field(default="127.0.0.1")
    bolt_port: int = Field(default=7687)
    bolt_auth_token: str | None = Field(default=None)
    bolt_server_agent: str = Field(default="Neo4j/5.26.0")
    bolt_log_queries: bool = Field(default=True)

    @field_validator("ana_max_handles_per_session", mode="before")
    @classmethod
    def optional_handle_limit(cls, value: object) -> object:
        """An omitted value or zero disables the optional handle-count ceiling."""
        return None if value in (0, "0") else value

    s3_access_key: str | None = Field(default=None)
    s3_secret_key: str | None = Field(default=None)
    s3_session_token: str | None = Field(default=None)
    s3_region: str | None = Field(default=None)
    s3_endpoint: str | None = Field(default=None)
    s3_scheme: str | None = Field(default=None)
    s3_anonymous: bool = Field(default=False)

    gcs_anonymous: bool = Field(default=False)
    gcs_access_token: str | None = Field(default=None)
    gcs_credential_token_expiration: datetime | None = Field(default=None)
    gcs_project_id: str | None = Field(default=None)
    gcs_endpoint: str | None = Field(default=None)
    gcs_scheme: str | None = Field(default=None)

    azure_account_name: str | None = Field(default=None)
    azure_account_key: str | None = Field(default=None)
    azure_sas_token: str | None = Field(default=None)
    azure_client_id: str | None = Field(default=None)
    azure_client_secret: str | None = Field(default=None)
    azure_tenant_id: str | None = Field(default=None)
    azure_blob_storage_authority: str | None = Field(default=None)
    azure_blob_storage_scheme: str | None = Field(default=None)
    azure_dfs_storage_authority: str | None = Field(default=None)
    azure_dfs_storage_scheme: str | None = Field(default=None)

"""Configuration classes for ACID Transaction Framework."""

from dataclasses import dataclass


@dataclass
class ConnectionConfig:
    """ClickHouse connection configuration."""
    host: str
    port: int = 8443
    username: str = "default"
    password: str = ""
    database: str = "default"
    secure: bool = True

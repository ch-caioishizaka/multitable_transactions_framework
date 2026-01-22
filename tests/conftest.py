"""Pytest configuration and shared fixtures."""

import os
from pathlib import Path

import pytest
import yaml

from acid_transactions import ConnectionConfig, ExecutorConfig


# Path to config file
CONFIG_PATH = Path(__file__).parent / "config.yaml"


def load_config() -> dict | None:
    """Load test configuration from YAML file.
    
    Returns:
        Config dict if file exists, None otherwise.
    """
    if not CONFIG_PATH.exists():
        return None
    
    with open(CONFIG_PATH) as f:
        return yaml.safe_load(f)


@pytest.fixture(scope="session")
def test_config() -> dict:
    """Load test configuration, skip if not available.
    
    This fixture is for integration tests that need real credentials.
    """
    config = load_config()
    if config is None:
        pytest.skip(
            f"Integration test config not found. "
            f"Copy config.example.yaml to config.yaml and fill in credentials."
        )
    return config


@pytest.fixture(scope="session")
def conn_config(test_config) -> ConnectionConfig:
    """Create ConnectionConfig from test configuration."""
    ch = test_config["clickhouse"]
    return ConnectionConfig(
        host=ch["host"],
        port=ch.get("port", 8443),
        username=ch.get("username", "default"),
        password=ch.get("password", ""),
        database=ch.get("database", "default"),
        secure=ch.get("secure", True),
    )


@pytest.fixture
def exec_config() -> ExecutorConfig:
    """Create ExecutorConfig with fast settings for testing."""
    return ExecutorConfig(
        parallel_inserts=False,
        parallel_commits=False,
        max_workers=4,
        pre_commit_delay_seconds=1.0,  # Shorter delay for tests
    )


@pytest.fixture
def exec_config_parallel() -> ExecutorConfig:
    """Create ExecutorConfig with parallelism enabled."""
    return ExecutorConfig(
        parallel_inserts=True,
        parallel_commits=True,
        max_workers=4,
        pre_commit_delay_seconds=1.0,
    )


# --- Markers ---

def pytest_configure(config):
    """Register custom markers."""
    config.addinivalue_line(
        "markers", "integration: mark test as integration test (requires config.yaml)"
    )


def pytest_collection_modifyitems(config, items):
    """Auto-skip integration tests if config not available."""
    if load_config() is not None:
        # Config exists, run all tests
        return
    
    skip_integration = pytest.mark.skip(
        reason="Integration tests require config.yaml"
    )
    
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip_integration)

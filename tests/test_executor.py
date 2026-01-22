"""Tests for Executor."""

import pytest
from unittest.mock import Mock, MagicMock, patch, call
from concurrent.futures import Future

from acid_transactions.executor import Executor, ExecutorConfig, ExecutionResult
from acid_transactions.config import ConnectionConfig
from acid_transactions.sql_parser import ParsedTransaction, ParsedInsertStatement
from acid_transactions.exceptions import ExecutionError, CommitError, ValidationError


def _create_ddl(engine: str = "MergeTree", order_by: str = "id") -> str:
    """Helper to create a mock CREATE TABLE statement."""
    return f"CREATE TABLE t (id UInt64) ENGINE = {engine} ORDER BY {order_by}"


class TestExecutorConfig:
    """Test ExecutorConfig defaults and behavior."""

    def test_default_config(self):
        config = ExecutorConfig()
        assert config.parallel_inserts is False
        assert config.parallel_commits is False
        assert config.max_workers == 4
        assert config.pre_commit_delay_seconds == 3.0

    def test_custom_config(self):
        config = ExecutorConfig(
            parallel_inserts=True,
            parallel_commits=True,
            max_workers=8,
            pre_commit_delay_seconds=1.0,
        )
        assert config.parallel_inserts is True
        assert config.parallel_commits is True
        assert config.max_workers == 8
        assert config.pre_commit_delay_seconds == 1.0


class TestExecutor:
    """Test suite for Executor."""

    @pytest.fixture
    def conn_config(self):
        return ConnectionConfig(
            host="localhost",
            port=8443,
            username="default",
            password="",
            database="default",
        )

    @pytest.fixture
    def exec_config(self):
        # Use 0 delay for faster tests
        return ExecutorConfig(pre_commit_delay_seconds=0)

    @pytest.fixture
    def sample_transaction(self):
        return ParsedTransaction(
            transaction_id="abc123def456",
            statements=[
                ParsedInsertStatement(
                    table="orders",
                    staging_table="orders_stg_abc123def456",
                    staging_sql="INSERT INTO orders_stg_abc123def456 (id) VALUES (1)",
                ),
            ],
        )

    @pytest.fixture
    def multi_table_transaction(self):
        return ParsedTransaction(
            transaction_id="txn123",
            statements=[
                ParsedInsertStatement(
                    table="orders",
                    staging_table="orders_stg_txn123",
                    staging_sql="INSERT INTO orders_stg_txn123 (id) VALUES (1)",
                ),
                ParsedInsertStatement(
                    table="items",
                    staging_table="items_stg_txn123",
                    staging_sql="INSERT INTO items_stg_txn123 (id) VALUES (2)",
                ),
            ],
        )

    # --- Staging Table Creation ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_creates_staging_tables(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        # Mock successful staging table creation
        mock_client.command.return_value = None
        # Mock system.parts query (no partitions = nothing to move)
        mock_client.query.return_value = Mock(result_rows=[])
        
        executor = Executor(conn_config, exec_config)
        executor.execute(sample_transaction)
        
        # Check CREATE OR REPLACE TABLE was called
        calls = mock_client.command.call_args_list
        create_call = calls[0]
        assert "CREATE OR REPLACE TABLE default.orders_stg_abc123def456 AS default.orders" in create_call[0][0]

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_staging_creation_failure_cleans_up(self, mock_cc, mock_validator_cls, conn_config, exec_config, multi_table_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # First staging table succeeds, second fails
        mock_client.command.side_effect = [
            None,  # CREATE orders_stg succeeds
            Exception("Disk full"),  # CREATE items_stg fails
            None,  # DROP orders_stg (cleanup)
        ]
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(multi_table_transaction)
        
        assert result.success is False
        assert "Disk full" in result.error
        
        # Verify cleanup was attempted
        drop_calls = [c for c in mock_client.command.call_args_list if "DROP" in str(c)]
        assert len(drop_calls) >= 1

    # --- INSERT Execution ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_executes_insert(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        # Mock command to return summary with written_rows
        mock_summary = Mock()
        mock_summary.written_rows = 1
        mock_client.command.return_value = mock_summary
        
        mock_client.query.return_value = Mock(result_rows=[])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is True
        # Check INSERT was executed
        insert_calls = [c for c in mock_client.command.call_args_list 
                       if "INSERT INTO" in str(c)]
        assert len(insert_calls) == 1

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_insert_failure_triggers_cleanup(self, mock_cc, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # CREATE succeeds, INSERT fails
        mock_client.command.side_effect = [
            None,  # CREATE staging
            Exception("Column mismatch"),  # INSERT fails
            None,  # DROP (cleanup)
        ]
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is False
        assert "Column mismatch" in result.error

    # --- Parallel Inserts ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_parallel_inserts(self, mock_cc, mock_validator_cls, conn_config, multi_table_transaction):
        exec_config = ExecutorConfig(parallel_inserts=True, max_workers=2, pre_commit_delay_seconds=0)
        
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_summary = Mock()
        mock_summary.written_rows = 1
        mock_client.command.return_value = mock_summary
        
        mock_client.query.return_value = Mock(result_rows=[])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(multi_table_transaction)
        
        assert result.success is True
        assert len(result.tables_affected) == 2

    # --- Commit (MOVE PARTITION) ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_moves_partitions_on_commit(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_client.command.return_value = None
        
        # system.parts returns one partition
        mock_client.query.return_value = Mock(result_rows=[("202401",)])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is True
        
        # Verify MOVE PARTITION was called
        move_calls = [c for c in mock_client.command.call_args_list 
                     if "MOVE PARTITION" in str(c)]
        assert len(move_calls) == 1
        assert "202401" in str(move_calls[0])

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_moves_multiple_partitions(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_client.command.return_value = None
        
        # system.parts returns multiple partitions
        mock_client.query.return_value = Mock(result_rows=[("202401",), ("202402",), ("202403",)])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is True
        
        move_calls = [c for c in mock_client.command.call_args_list 
                     if "MOVE PARTITION" in str(c)]
        assert len(move_calls) == 3

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_commit_failure_reports_error(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        def command_side_effect(sql):
            if "MOVE PARTITION" in sql:
                raise Exception("Partition locked")
            return None
        
        mock_client.command.side_effect = command_side_effect
        
        mock_client.query.return_value = Mock(result_rows=[("202401",)])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is False
        assert "Partition locked" in result.error

    # --- Parallel Commits ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_parallel_commits(self, mock_cc, mock_validator_cls, conn_config, multi_table_transaction):
        exec_config = ExecutorConfig(parallel_commits=True, max_workers=2, pre_commit_delay_seconds=0)
        
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_client.command.return_value = None
        
        mock_client.query.return_value = Mock(result_rows=[("p1",)])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(multi_table_transaction)
        
        assert result.success is True

    # --- Validation Before Commit ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_validates_before_commit(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        mock_client.command.return_value = None
        
        # Mock validator to raise error on compatibility check
        mock_validator = Mock()
        mock_validator.validate_staging_compatibility.side_effect = ValidationError("ORDER BY mismatch")
        mock_validator_cls.return_value = mock_validator
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is False
        assert "ORDER BY mismatch" in result.error

    # --- Cleanup ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_cleanup_drops_staging_tables(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_client.command.return_value = None
        mock_client.query.return_value = Mock(result_rows=[])
        
        executor = Executor(conn_config, exec_config)
        executor.execute(sample_transaction)
        
        # Verify DROP was called
        drop_calls = [c for c in mock_client.command.call_args_list 
                     if "DROP TABLE IF EXISTS" in str(c)]
        assert len(drop_calls) == 1

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_cleanup_on_failure(self, mock_cc, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # CREATE succeeds, INSERT fails
        mock_client.command.side_effect = [
            None,  # CREATE
            Exception("Insert error"),  # INSERT
            None,  # DROP (cleanup)
        ]
        
        executor = Executor(conn_config, exec_config)
        executor.execute(sample_transaction)
        
        # Verify cleanup attempted even on failure
        drop_calls = [c for c in mock_client.command.call_args_list 
                     if "DROP" in str(c)]
        assert len(drop_calls) >= 1

    # --- Result Building ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_success_result(self, mock_cc, mock_validator_cls, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_summary = Mock()
        mock_summary.written_rows = 5
        mock_client.command.return_value = mock_summary
        
        mock_client.query.return_value = Mock(result_rows=[])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is True
        assert result.transaction_id == "abc123def456"
        assert result.rows_inserted == 5
        assert result.tables_affected == ["orders"]
        assert result.error is None

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_failure_result(self, mock_cc, conn_config, exec_config, sample_transaction):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        mock_client.command.side_effect = Exception("Connection refused")
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(sample_transaction)
        
        assert result.success is False
        assert result.transaction_id == "abc123def456"
        assert "Connection refused" in result.error
        assert result.tables_affected == ["orders"]

    # --- Database Prefix Handling ---

    @patch("acid_transactions.executor.SchemaValidator")
    @patch("acid_transactions.executor.clickhouse_connect")
    def test_handles_database_prefix(self, mock_cc, mock_validator_cls, conn_config, exec_config):
        parsed = ParsedTransaction(
            transaction_id="txn123",
            statements=[
                ParsedInsertStatement(
                    table="mydb.orders",
                    staging_table="mydb.orders_stg_txn123",
                    staging_sql="INSERT INTO mydb.orders_stg_txn123 (id) VALUES (1)",
                ),
            ],
        )
        
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        # Mock validator
        mock_validator = Mock()
        mock_validator_cls.return_value = mock_validator
        
        mock_client.command.return_value = None
        mock_client.query.return_value = Mock(result_rows=[("p1",)])
        
        executor = Executor(conn_config, exec_config)
        result = executor.execute(parsed)
        
        assert result.success is True
        
        # Verify system.parts query uses correct database
        parts_query = [c for c in mock_client.query.call_args_list 
                      if "system.parts" in str(c)]
        assert len(parts_query) == 1
        assert "mydb" in str(parts_query[0])

    # --- Context Manager ---

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_context_manager(self, mock_cc, conn_config, exec_config):
        mock_client = MagicMock()
        mock_cc.get_client.return_value = mock_client
        
        with Executor(conn_config, exec_config) as executor:
            assert executor._primary_client is not None
        
        # Verify close was called
        mock_client.close.assert_called()

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_close_closes_all_clients(self, mock_cc, conn_config):
        exec_config = ExecutorConfig(parallel_inserts=True, max_workers=2, pre_commit_delay_seconds=0)
        
        mock_clients = [MagicMock() for _ in range(3)]
        mock_cc.get_client.side_effect = mock_clients
        
        executor = Executor(conn_config, exec_config)
        executor._ensure_primary_client()
        executor._get_client_pool(2)
        
        executor.close()
        
        for client in mock_clients:
            client.close.assert_called()


class TestParseTableName:
    """Test _parse_table_name helper."""

    @pytest.fixture
    def conn_config(self):
        return ConnectionConfig(
            host="localhost",
            database="default",
        )

    @pytest.fixture
    def executor(self, conn_config):
        return Executor(conn_config)

    def test_simple_table_name(self, executor):
        db, table = executor._parse_table_name("orders")
        assert db == "default"
        assert table == "orders"

    def test_database_prefixed(self, executor):
        db, table = executor._parse_table_name("mydb.orders")
        assert db == "mydb"
        assert table == "orders"

    def test_complex_table_name(self, executor):
        db, table = executor._parse_table_name("mydb.orders_stg_abc123")
        assert db == "mydb"
        assert table == "orders_stg_abc123"


class TestClientPool:
    """Test client pool management."""

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_creates_clients_on_demand(self, mock_cc):
        conn_config = ConnectionConfig(host="localhost")
        mock_cc.get_client.return_value = MagicMock()
        
        executor = Executor(conn_config)
        
        # Request 3 clients
        pool = executor._get_client_pool(3)
        
        assert len(pool) == 3
        assert mock_cc.get_client.call_count == 3

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_reuses_existing_clients(self, mock_cc):
        conn_config = ConnectionConfig(host="localhost")
        mock_cc.get_client.return_value = MagicMock()
        
        executor = Executor(conn_config)
        
        # Request 2 clients twice
        pool1 = executor._get_client_pool(2)
        pool2 = executor._get_client_pool(2)
        
        assert pool1 == pool2
        assert mock_cc.get_client.call_count == 2  # Only created once

    @patch("acid_transactions.executor.clickhouse_connect")
    def test_expands_pool_when_needed(self, mock_cc):
        conn_config = ConnectionConfig(host="localhost")
        mock_cc.get_client.return_value = MagicMock()
        
        executor = Executor(conn_config)
        
        # Request 2, then 4
        executor._get_client_pool(2)
        executor._get_client_pool(4)
        
        assert len(executor._clients) == 4
        assert mock_cc.get_client.call_count == 4

"""Tests for TransactionManager."""

import pytest
from unittest.mock import Mock, patch, MagicMock

from acid_transactions import (
    TransactionManager,
    ConnectionConfig,
    TransactionResult,
    SQLParserError,
    ValidationError,
)
from acid_transactions.executor import ExecutionResult


class TestTransactionManager:
    """Test suite for TransactionManager."""

    @pytest.fixture
    def conn_config(self):
        return ConnectionConfig(
            host="localhost",
            port=8443,
            username="default",
            password="",
            database="default",
        )

    # --- Initialization ---

    def test_init_with_config_only(self, conn_config):
        """Test initialization with just ConnectionConfig."""
        txn = TransactionManager(conn_config)
        assert txn._config == conn_config
        assert txn._context == ""

    def test_init_with_context(self, conn_config):
        """Test initialization with context parameter."""
        txn = TransactionManager(conn_config, context="request-123")
        assert txn._context == "request-123"

    # --- Context Manager ---

    def test_context_manager(self, conn_config):
        """Test TransactionManager works as context manager."""
        with TransactionManager(conn_config) as txn:
            assert isinstance(txn, TransactionManager)

    # --- Successful Execution ---

    @patch("acid_transactions.transaction_manager.Executor")
    @patch("acid_transactions.transaction_manager.SchemaValidator")
    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_success(self, mock_parser_cls, mock_validator_cls, mock_executor_cls, conn_config):
        """Test successful transaction execution."""
        # Setup parser mock
        mock_parser = Mock()
        mock_parsed = Mock()
        mock_parsed.transaction_id = "txn123"
        mock_parsed.statements = [
            Mock(table="orders", staging_table="orders_stg_txn123", staging_sql="..."),
        ]
        mock_parser.parse.return_value = mock_parsed
        mock_parser_cls.return_value = mock_parser
        
        # Setup validator mock
        mock_validator = Mock()
        mock_validator.__enter__ = Mock(return_value=mock_validator)
        mock_validator.__exit__ = Mock(return_value=None)
        mock_validator_cls.return_value = mock_validator
        
        # Setup executor mock
        mock_executor = Mock()
        mock_executor.__enter__ = Mock(return_value=mock_executor)
        mock_executor.__exit__ = Mock(return_value=None)
        mock_executor.execute.return_value = ExecutionResult(
            success=True,
            transaction_id="txn123",
            rows_inserted=5,
            tables_affected=["orders"],
            details=[{"table": "orders", "rows": 5}],
        )
        mock_executor_cls.return_value = mock_executor
        
        # Execute
        txn = TransactionManager(conn_config)
        result = txn.execute("INSERT INTO orders (id) VALUES (1)")
        
        # Verify result
        assert result.success is True
        assert result.transaction_id == "txn123"
        assert result.rows_inserted == 5
        assert result.tables_affected == ["orders"]
        assert result.error is None

    @patch("acid_transactions.transaction_manager.Executor")
    @patch("acid_transactions.transaction_manager.SchemaValidator")
    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_passes_context_to_parser(self, mock_parser_cls, mock_validator_cls, mock_executor_cls, conn_config):
        """Test that context is passed to SQLParser."""
        # Setup mocks
        mock_parser = Mock()
        mock_parsed = Mock()
        mock_parsed.transaction_id = "txn123"
        mock_parsed.statements = []
        mock_parser.parse.return_value = mock_parsed
        mock_parser_cls.return_value = mock_parser
        
        mock_validator = Mock()
        mock_validator.__enter__ = Mock(return_value=mock_validator)
        mock_validator.__exit__ = Mock(return_value=None)
        mock_validator_cls.return_value = mock_validator
        
        mock_executor = Mock()
        mock_executor.__enter__ = Mock(return_value=mock_executor)
        mock_executor.__exit__ = Mock(return_value=None)
        mock_executor.execute.return_value = ExecutionResult(
            success=True, transaction_id="txn123"
        )
        mock_executor_cls.return_value = mock_executor
        
        # Execute with context
        txn = TransactionManager(conn_config, context="my-request-id")
        txn.execute("INSERT INTO t (x) VALUES (1)")
        
        # Verify parser was created with context
        mock_parser_cls.assert_called_once_with(context="my-request-id")

    # --- Parse Errors ---

    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_returns_error_on_parse_failure(self, mock_parser_cls, conn_config):
        """Test that parse errors are returned in result, not raised."""
        mock_parser = Mock()
        mock_parser.parse.side_effect = SQLParserError("Only INSERT statements allowed")
        mock_parser_cls.return_value = mock_parser
        
        txn = TransactionManager(conn_config)
        result = txn.execute("SELECT * FROM orders")
        
        assert result.success is False
        assert "Parse error" in result.error
        assert "Only INSERT" in result.error
        assert result.transaction_id == ""

    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_returns_error_on_empty_sql(self, mock_parser_cls, conn_config):
        """Test that empty SQL returns error."""
        mock_parser = Mock()
        mock_parser.parse.side_effect = SQLParserError("No valid INSERT statements found")
        mock_parser_cls.return_value = mock_parser
        
        txn = TransactionManager(conn_config)
        result = txn.execute("")
        
        assert result.success is False
        assert "Parse error" in result.error

    # --- Validation Errors ---

    @patch("acid_transactions.transaction_manager.SchemaValidator")
    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_returns_error_on_validation_failure(self, mock_parser_cls, mock_validator_cls, conn_config):
        """Test that validation errors are returned in result."""
        # Setup parser mock
        mock_parser = Mock()
        mock_parsed = Mock()
        mock_parsed.transaction_id = "txn123"
        mock_parsed.statements = [
            Mock(table="missing_table", staging_table="...", staging_sql="..."),
        ]
        mock_parser.parse.return_value = mock_parsed
        mock_parser_cls.return_value = mock_parser
        
        # Setup validator to raise error
        mock_validator = Mock()
        mock_validator.__enter__ = Mock(return_value=mock_validator)
        mock_validator.__exit__ = Mock(return_value=None)
        mock_validator.validate.side_effect = ValidationError("Table does not exist: missing_table")
        mock_validator_cls.return_value = mock_validator
        
        txn = TransactionManager(conn_config)
        result = txn.execute("INSERT INTO missing_table (id) VALUES (1)")
        
        assert result.success is False
        assert "Validation error" in result.error
        assert "does not exist" in result.error
        assert result.transaction_id == "txn123"
        assert result.tables_affected == ["missing_table"]

    @patch("acid_transactions.transaction_manager.SchemaValidator")
    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_returns_error_on_wrong_engine(self, mock_parser_cls, mock_validator_cls, conn_config):
        """Test that wrong engine type returns validation error."""
        mock_parser = Mock()
        mock_parsed = Mock()
        mock_parsed.transaction_id = "txn123"
        mock_parsed.statements = [
            Mock(table="memory_table", staging_table="...", staging_sql="..."),
        ]
        mock_parser.parse.return_value = mock_parsed
        mock_parser_cls.return_value = mock_parser
        
        mock_validator = Mock()
        mock_validator.__enter__ = Mock(return_value=mock_validator)
        mock_validator.__exit__ = Mock(return_value=None)
        mock_validator.validate.side_effect = ValidationError(
            "Table memory_table uses engine 'Memory'. Only MergeTree-family engines support MOVE PARTITION."
        )
        mock_validator_cls.return_value = mock_validator
        
        txn = TransactionManager(conn_config)
        result = txn.execute("INSERT INTO memory_table (id) VALUES (1)")
        
        assert result.success is False
        assert "Memory" in result.error
        assert "MergeTree" in result.error

    # --- Execution Errors ---

    @patch("acid_transactions.transaction_manager.Executor")
    @patch("acid_transactions.transaction_manager.SchemaValidator")
    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_returns_error_on_executor_failure(self, mock_parser_cls, mock_validator_cls, mock_executor_cls, conn_config):
        """Test that executor errors are returned in result."""
        # Setup parser mock
        mock_parser = Mock()
        mock_parsed = Mock()
        mock_parsed.transaction_id = "txn123"
        mock_parsed.statements = [
            Mock(table="orders", staging_table="orders_stg_txn123", staging_sql="..."),
        ]
        mock_parser.parse.return_value = mock_parsed
        mock_parser_cls.return_value = mock_parser
        
        # Setup validator mock (passes)
        mock_validator = Mock()
        mock_validator.__enter__ = Mock(return_value=mock_validator)
        mock_validator.__exit__ = Mock(return_value=None)
        mock_validator_cls.return_value = mock_validator
        
        # Setup executor to return failure
        mock_executor = Mock()
        mock_executor.__enter__ = Mock(return_value=mock_executor)
        mock_executor.__exit__ = Mock(return_value=None)
        mock_executor.execute.return_value = ExecutionResult(
            success=False,
            transaction_id="txn123",
            tables_affected=["orders"],
            error="Failed to move partition: Disk full",
        )
        mock_executor_cls.return_value = mock_executor
        
        txn = TransactionManager(conn_config)
        result = txn.execute("INSERT INTO orders (id) VALUES (1)")
        
        assert result.success is False
        assert result.transaction_id == "txn123"
        assert "Disk full" in result.error

    # --- Multi-Table Transactions ---

    @patch("acid_transactions.transaction_manager.Executor")
    @patch("acid_transactions.transaction_manager.SchemaValidator")
    @patch("acid_transactions.transaction_manager.SQLParser")
    def test_execute_multi_table_success(self, mock_parser_cls, mock_validator_cls, mock_executor_cls, conn_config):
        """Test successful multi-table transaction."""
        mock_parser = Mock()
        mock_parsed = Mock()
        mock_parsed.transaction_id = "txn123"
        mock_parsed.statements = [
            Mock(table="orders", staging_table="orders_stg_txn123", staging_sql="..."),
            Mock(table="items", staging_table="items_stg_txn123", staging_sql="..."),
        ]
        mock_parser.parse.return_value = mock_parsed
        mock_parser_cls.return_value = mock_parser
        
        mock_validator = Mock()
        mock_validator.__enter__ = Mock(return_value=mock_validator)
        mock_validator.__exit__ = Mock(return_value=None)
        mock_validator_cls.return_value = mock_validator
        
        mock_executor = Mock()
        mock_executor.__enter__ = Mock(return_value=mock_executor)
        mock_executor.__exit__ = Mock(return_value=None)
        mock_executor.execute.return_value = ExecutionResult(
            success=True,
            transaction_id="txn123",
            rows_inserted=3,
            tables_affected=["orders", "items"],
            details=[
                {"table": "orders", "rows": 1},
                {"table": "items", "rows": 2},
            ],
        )
        mock_executor_cls.return_value = mock_executor
        
        txn = TransactionManager(conn_config)
        result = txn.execute("""
            INSERT INTO orders (id) VALUES (1);
            INSERT INTO items (order_id, sku) VALUES (1, 'A');
            INSERT INTO items (order_id, sku) VALUES (1, 'B');
        """)
        
        assert result.success is True
        assert result.rows_inserted == 3
        assert result.tables_affected == ["orders", "items"]
        assert len(result.details) == 2


class TestTransactionResult:
    """Test TransactionResult dataclass."""

    def test_default_values(self):
        """Test TransactionResult default values."""
        result = TransactionResult(success=True)
        
        assert result.success is True
        assert result.transaction_id == ""
        assert result.rows_inserted == 0
        assert result.tables_affected == []
        assert result.details == []
        assert result.error is None

    def test_full_construction(self):
        """Test TransactionResult with all fields."""
        result = TransactionResult(
            success=True,
            transaction_id="abc123",
            rows_inserted=10,
            tables_affected=["orders", "items"],
            details=[{"table": "orders", "rows": 5}],
            error=None,
        )
        
        assert result.success is True
        assert result.transaction_id == "abc123"
        assert result.rows_inserted == 10
        assert result.tables_affected == ["orders", "items"]
        assert len(result.details) == 1

    def test_failure_result(self):
        """Test TransactionResult for failed transaction."""
        result = TransactionResult(
            success=False,
            transaction_id="abc123",
            tables_affected=["orders"],
            error="Connection refused",
        )
        
        assert result.success is False
        assert result.error == "Connection refused"
        assert result.rows_inserted == 0

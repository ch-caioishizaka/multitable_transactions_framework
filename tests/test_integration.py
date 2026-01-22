"""Integration tests against real ClickHouse instance.

These tests require a config.yaml file with valid credentials.
They will be automatically skipped if config.yaml is not present.

Run with: pytest tests/test_integration.py -v
"""

import uuid
import pytest

from acid_transactions import (
    ConnectionConfig,
    SQLParser,
    SchemaValidator,
    Executor,
    ExecutorConfig,
    ParsedInsertStatement,
    TransactionManager,
)


def unique_suffix() -> str:
    """Generate a unique suffix for test table names."""
    return uuid.uuid4().hex[:8]


@pytest.mark.integration
class TestSchemaValidatorIntegration:
    """Integration tests for SchemaValidator."""

    @pytest.fixture
    def test_table(self, conn_config):
        """Create a test table and clean up after."""
        import clickhouse_connect
        
        suffix = unique_suffix()
        table_name = f"test_validator_{suffix}"
        
        client = clickhouse_connect.get_client(
            host=conn_config.host,
            port=conn_config.port,
            username=conn_config.username,
            password=conn_config.password,
            database=conn_config.database,
            secure=conn_config.secure,
        )
        
        # Create test table
        client.command(f"""
            CREATE TABLE {table_name} (
                id UInt64,
                name String,
                created_at DateTime DEFAULT now()
            )
            ENGINE = MergeTree()
            PARTITION BY toYYYYMM(created_at)
            ORDER BY id
        """)
        
        yield table_name, client
        
        # Cleanup
        client.command(f"DROP TABLE IF EXISTS {table_name}")
        client.close()

    def test_validates_existing_table(self, test_table, conn_config):
        """Test validation passes for existing MergeTree table."""
        table_name, client = test_table
        
        validator = SchemaValidator(conn_config)
        
        from acid_transactions import ParsedTransaction
        parsed = ParsedTransaction(
            transaction_id="test123",
            statements=[
                ParsedInsertStatement(
                    table=table_name,
                    staging_table=f"{table_name}_stg_test123",
                    staging_sql=f"INSERT INTO {table_name}_stg_test123 (id, name) VALUES (1, 'test')",
                ),
            ],
        )
        
        # Should not raise
        validator.validate(parsed)
        validator.close()


@pytest.mark.integration
class TestExecutorIntegration:
    """Integration tests for Executor."""

    @pytest.fixture
    def test_table(self, conn_config):
        """Create a test table and clean up after."""
        import clickhouse_connect
        
        suffix = unique_suffix()
        table_name = f"test_executor_{suffix}"
        
        client = clickhouse_connect.get_client(
            host=conn_config.host,
            port=conn_config.port,
            username=conn_config.username,
            password=conn_config.password,
            database=conn_config.database,
            secure=conn_config.secure,
        )
        
        # Create test table
        client.command(f"""
            CREATE TABLE {table_name} (
                id UInt64,
                name String,
                amount UInt64,
                created_at DateTime DEFAULT now()
            )
            ENGINE = MergeTree()
            PARTITION BY toYYYYMM(created_at)
            ORDER BY id
        """)
        
        yield table_name, client
        
        # Cleanup - drop test table and any staging tables
        client.command(f"DROP TABLE IF EXISTS {table_name}")
        # Query for any leftover staging tables
        result = client.query(f"""
            SELECT name FROM system.tables 
            WHERE database = '{conn_config.database}' 
            AND name LIKE '{table_name}_stg_%'
        """)
        for row in result.result_rows:
            client.command(f"DROP TABLE IF EXISTS {row[0]}")
        client.close()

    def test_full_transaction_flow(self, conn_config, exec_config, test_table):
        """Test complete transaction: parse -> execute -> commit."""
        table_name, client = test_table
        
        # Parse SQL
        parser = SQLParser(context="integration_test")
        sql = f"""
            INSERT INTO {table_name} (id, name, amount) VALUES (1, 'Alice', 100);
            INSERT INTO {table_name} (id, name, amount) VALUES (2, 'Bob', 200);
        """
        parsed = parser.parse(sql)
        
        # Debug: print the generated SQL
        print(f"Generated staging SQL: {parsed.statements[0].staging_sql}")
        
        # Execute transaction
        with Executor(conn_config, exec_config) as executor:
            result = executor.execute(parsed)
        
        assert result.success is True, f"Transaction failed: {result.error}"
        
        # Verify data was inserted
        query_result = client.query(f"SELECT count() FROM {table_name}")
        count = query_result.result_rows[0][0]
        assert count == 2, f"Expected 2 rows, got {count}"

    def test_rollback_on_failure(self, conn_config, exec_config, test_table):
        """Test that failed transactions don't leave partial data."""
        table_name, client = test_table
        
        # First, insert some baseline data
        client.command(f"INSERT INTO {table_name} (id, name, amount) VALUES (100, 'Baseline', 0)")
        
        # Parse valid SQL first
        parser = SQLParser(context="integration_test")
        sql = f"INSERT INTO {table_name} (id, name, amount) VALUES (1, 'Alice', 100)"
        parsed = parser.parse(sql)
        
        # Manually break the staging SQL to cause a failure - use wrong type for id
        broken_sql = f"INSERT INTO {parsed.statements[0].staging_table} (id, name, amount) VALUES ('not_a_number', 'Test', 100)"
        
        # Create a new ParsedInsertStatement with the broken SQL
        broken_stmt = ParsedInsertStatement(
            table=parsed.statements[0].table,
            staging_table=parsed.statements[0].staging_table,
            staging_sql=broken_sql,
        )
        parsed.statements[0] = broken_stmt
        
        with Executor(conn_config, exec_config) as executor:
            result = executor.execute(parsed)
        
        # Transaction should have failed
        assert result.success is False
        
        # Original data should still be there, no partial inserts
        query_result = client.query(f"SELECT count() FROM {table_name}")
        count = query_result.result_rows[0][0]
        assert count == 1, f"Expected 1 row (baseline only), got {count}"

    @pytest.fixture
    def multi_table_setup(self, conn_config):
        """Create multiple test tables and clean up after."""
        import clickhouse_connect
        
        suffix = unique_suffix()
        orders_table = f"test_orders_{suffix}"
        items_table = f"test_items_{suffix}"
        
        client = clickhouse_connect.get_client(
            host=conn_config.host,
            port=conn_config.port,
            username=conn_config.username,
            password=conn_config.password,
            database=conn_config.database,
            secure=conn_config.secure,
        )
        
        # Create tables
        client.command(f"""
            CREATE TABLE {orders_table} (
                id UInt64,
                customer String,
                created_at DateTime DEFAULT now()
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(created_at)
            ORDER BY id
        """)
        
        client.command(f"""
            CREATE TABLE {items_table} (
                id UInt64,
                order_id UInt64,
                product String,
                created_at DateTime DEFAULT now()
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(created_at)
            ORDER BY id
        """)
        
        yield orders_table, items_table, client, conn_config.database
        
        # Cleanup
        client.command(f"DROP TABLE IF EXISTS {orders_table}")
        client.command(f"DROP TABLE IF EXISTS {items_table}")
        # Clean up any staging tables
        result = client.query(f"""
            SELECT name FROM system.tables 
            WHERE database = '{conn_config.database}' 
            AND (name LIKE '{orders_table}_stg_%' OR name LIKE '{items_table}_stg_%')
        """)
        for row in result.result_rows:
            client.command(f"DROP TABLE IF EXISTS {row[0]}")
        client.close()

    def test_multi_table_transaction(self, conn_config, exec_config, multi_table_setup):
        """Test transaction spanning multiple tables."""
        orders_table, items_table, client, database = multi_table_setup
        
        # Parse and execute multi-table transaction
        parser = SQLParser(context="integration_test")
        sql = f"""
            INSERT INTO {orders_table} (id, customer) VALUES (1, 'Alice');
            INSERT INTO {items_table} (id, order_id, product) VALUES (1, 1, 'Widget');
            INSERT INTO {items_table} (id, order_id, product) VALUES (2, 1, 'Gadget');
        """
        parsed = parser.parse(sql)
        
        # Debug: print the generated SQL
        for stmt in parsed.statements:
            print(f"Generated staging SQL: {stmt.staging_sql}")
        
        with Executor(conn_config, exec_config) as executor:
            result = executor.execute(parsed)
        
        assert result.success is True, f"Transaction failed: {result.error}"
        
        # Verify both tables have data
        orders_count = client.query(f"SELECT count() FROM {orders_table}").result_rows[0][0]
        items_count = client.query(f"SELECT count() FROM {items_table}").result_rows[0][0]
        
        assert orders_count == 1
        assert items_count == 2


@pytest.mark.integration
class TestTransactionManagerIntegration:
    """Integration tests for TransactionManager (the main public API)."""

    @pytest.fixture
    def test_table(self, conn_config):
        """Create a test table and clean up after."""
        import clickhouse_connect
        
        suffix = unique_suffix()
        table_name = f"test_txnmgr_{suffix}"
        
        client = clickhouse_connect.get_client(
            host=conn_config.host,
            port=conn_config.port,
            username=conn_config.username,
            password=conn_config.password,
            database=conn_config.database,
            secure=conn_config.secure,
        )
        
        # Create test table
        client.command(f"""
            CREATE TABLE {table_name} (
                id UInt64,
                name String,
                amount UInt64,
                created_at DateTime DEFAULT now()
            )
            ENGINE = MergeTree()
            PARTITION BY toYYYYMM(created_at)
            ORDER BY id
        """)
        
        yield table_name, client
        
        # Cleanup - drop test table and any staging tables
        client.command(f"DROP TABLE IF EXISTS {table_name}")
        result = client.query(f"""
            SELECT name FROM system.tables 
            WHERE database = '{conn_config.database}' 
            AND name LIKE '{table_name}_stg_%'
        """)
        for row in result.result_rows:
            client.command(f"DROP TABLE IF EXISTS {row[0]}")
        client.close()

    def test_execute_simple_transaction(self, conn_config, test_table):
        """Test TransactionManager.execute() with a simple transaction."""
        table_name, client = test_table
        
        with TransactionManager(conn_config, context="integration_test") as txn:
            result = txn.execute(f"""
                INSERT INTO {table_name} (id, name, amount) VALUES (1, 'Alice', 100);
                INSERT INTO {table_name} (id, name, amount) VALUES (2, 'Bob', 200);
            """)
        
        assert result.success is True, f"Transaction failed: {result.error}"
        assert len(result.transaction_id) == 32
        assert table_name in result.tables_affected
        
        # Verify data was inserted
        query_result = client.query(f"SELECT count() FROM {table_name}")
        count = query_result.result_rows[0][0]
        assert count == 2

    def test_execute_returns_error_on_invalid_sql(self, conn_config):
        """Test that invalid SQL returns error in result, not exception."""
        with TransactionManager(conn_config) as txn:
            result = txn.execute("INSERT INTO nonexistent_table (id) VALUES (1)")
        
        assert result.success is False
        assert result.error is not None
        assert "Validation error" in result.error or "does not exist" in result.error

    def test_execute_returns_error_on_parse_failure(self, conn_config):
        """Test that parse errors return error in result."""
        with TransactionManager(conn_config) as txn:
            result = txn.execute("SELECT * FROM orders")  # Not an INSERT
        
        assert result.success is False
        assert result.error is not None
        assert "Parse error" in result.error

@pytest.mark.integration
class TestNonPartitionedTables:
    """Integration tests for tables without PARTITION BY clause."""

    @pytest.fixture
    def non_partitioned_table(self, conn_config):
        """Create a non-partitioned test table and clean up after."""
        import clickhouse_connect
        
        suffix = unique_suffix()
        table_name = f"test_no_partition_{suffix}"
        
        client = clickhouse_connect.get_client(
            host=conn_config.host,
            port=conn_config.port,
            username=conn_config.username,
            password=conn_config.password,
            database=conn_config.database,
            secure=conn_config.secure,
        )
        
        # Create table WITHOUT PARTITION BY
        client.command(f"""
            CREATE TABLE {table_name} (
                id UInt64,
                name String,
                value Float64
            )
            ENGINE = MergeTree()
            ORDER BY id
        """)
        
        yield table_name, client
        
        # Cleanup
        client.command(f"DROP TABLE IF EXISTS {table_name}")
        result = client.query(f"""
            SELECT name FROM system.tables 
            WHERE database = '{conn_config.database}' 
            AND name LIKE '{table_name}_stg_%'
        """)
        for row in result.result_rows:
            client.command(f"DROP TABLE IF EXISTS {row[0]}")
        client.close()

    def test_transaction_on_non_partitioned_table(self, conn_config, exec_config, non_partitioned_table):
        """Test that transactions work on tables without PARTITION BY."""
        table_name, client = non_partitioned_table
        
        parser = SQLParser(context="integration_test")
        sql = f"""
            INSERT INTO {table_name} (id, name, value) VALUES (1, 'Alice', 100.5);
            INSERT INTO {table_name} (id, name, value) VALUES (2, 'Bob', 200.75);
        """
        parsed = parser.parse(sql)
        
        with Executor(conn_config, exec_config) as executor:
            result = executor.execute(parsed)
        
        assert result.success is True, f"Transaction failed: {result.error}"
        
        # Verify data was inserted
        query_result = client.query(f"SELECT count() FROM {table_name}")
        count = query_result.result_rows[0][0]
        assert count == 2, f"Expected 2 rows, got {count}"
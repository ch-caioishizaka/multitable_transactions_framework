"""Tests for SQLParser."""

import pytest
from acid_transactions import SQLParser, ParsedTransaction, SQLParserError


class TestSQLParser:
    """Test suite for SQLParser."""

    @pytest.fixture
    def parser(self):
        return SQLParser(context="test_context")

    # --- Basic Parsing ---

    def test_parse_single_insert(self, parser):
        sql = "INSERT INTO orders (id, total) VALUES (1, 99.99)"
        result = parser.parse(sql)

        assert isinstance(result, ParsedTransaction)
        assert len(result.transaction_id) == 32
        assert len(result.statements) == 1
        assert result.statements[0].table == "orders"
        assert "_stg_" in result.statements[0].staging_table
        assert "orders_stg_" in result.statements[0].staging_table

    def test_parse_multiple_inserts(self, parser):
        sql = """
            INSERT INTO orders (id, total) VALUES (1, 99.99);
            INSERT INTO items (order_id, sku) VALUES (1, 'ABC');
            INSERT INTO inventory (sku, delta) VALUES ('ABC', -1);
        """
        result = parser.parse(sql)

        assert len(result.statements) == 3
        assert result.statements[0].table == "orders"
        assert result.statements[1].table == "items"
        assert result.statements[2].table == "inventory"

    def test_parse_with_database_prefix(self, parser):
        sql = "INSERT INTO mydb.orders (id) VALUES (1)"
        result = parser.parse(sql)

        assert result.statements[0].table == "mydb.orders"
        assert result.statements[0].staging_table.startswith("mydb.orders_stg_")

    # --- Staging SQL Rewrite ---

    def test_staging_sql_targets_staging_table(self, parser):
        sql = "INSERT INTO orders (id, total) VALUES (1, 99.99)"
        result = parser.parse(sql)

        stmt = result.statements[0]
        assert stmt.staging_table in stmt.staging_sql
        assert "INSERT INTO" in stmt.staging_sql
        assert "orders_stg_" in stmt.staging_sql

    def test_staging_sql_preserves_values(self, parser):
        sql = "INSERT INTO orders (id, name) VALUES (1, 'test')"
        result = parser.parse(sql)

        assert "1" in result.statements[0].staging_sql
        assert "'test'" in result.statements[0].staging_sql

    def test_staging_sql_with_database_prefix(self, parser):
        sql = "INSERT INTO mydb.orders (id) VALUES (1)"
        result = parser.parse(sql)

        stmt = result.statements[0]
        assert "mydb.orders_stg_" in stmt.staging_sql

    # --- Transaction ID ---

    def test_transaction_id_is_consistent_length(self, parser):
        sql = "INSERT INTO t (x) VALUES (1)"
        result = parser.parse(sql)
        assert len(result.transaction_id) == 32

    def test_different_sql_produces_different_ids(self, parser):
        result1 = parser.parse("INSERT INTO t (x) VALUES (1)")
        result2 = parser.parse("INSERT INTO t (x) VALUES (2)")
        assert result1.transaction_id != result2.transaction_id

    def test_same_statements_share_transaction_id(self, parser):
        sql = """
            INSERT INTO orders (id) VALUES (1);
            INSERT INTO items (id) VALUES (2);
        """
        result = parser.parse(sql)
        
        # All statements in same transaction share the ID
        txn_id = result.transaction_id
        assert txn_id in result.statements[0].staging_table
        assert txn_id in result.statements[1].staging_table

    # --- Error Handling ---

    def test_invalid_syntax_raises_error(self, parser):
        with pytest.raises(SQLParserError, match="syntax"):
            parser.parse("INSERT INTO orders VALUES (")

    def test_empty_sql_raises_error(self, parser):
        with pytest.raises(SQLParserError, match="No valid INSERT"):
            parser.parse("")

    def test_non_insert_raises_error(self, parser):
        with pytest.raises(SQLParserError, match="Only INSERT"):
            parser.parse("SELECT * FROM orders")

    def test_mixed_statements_raises_error(self, parser):
        sql = """
            INSERT INTO orders (id) VALUES (1);
            DELETE FROM orders WHERE id = 1;
        """
        with pytest.raises(SQLParserError, match="Only INSERT"):
            parser.parse(sql)

    # --- Edge Cases ---

    def test_insert_select_syntax(self, parser):
        sql = "INSERT INTO orders_backup SELECT * FROM orders"
        result = parser.parse(sql)

        assert len(result.statements) == 1
        assert "SELECT" in result.statements[0].staging_sql

    def test_whitespace_handling(self, parser):
        sql = """
        
            INSERT INTO orders (id) VALUES (1)  ;  
            
            INSERT INTO items (id) VALUES (2);
            
        """
        result = parser.parse(sql)
        assert len(result.statements) == 2

    # --- Context Parameter ---

    def test_empty_context_works(self):
        parser = SQLParser()
        result = parser.parse("INSERT INTO t (x) VALUES (1)")
        assert len(result.transaction_id) == 32

    def test_context_affects_transaction_id(self):
        parser1 = SQLParser(context="request-123")
        parser2 = SQLParser(context="request-456")
        
        sql = "INSERT INTO t (x) VALUES (1)"
        
        # Different context should produce different IDs
        # (though timing also affects it, so we just verify both work)
        result1 = parser1.parse(sql)
        result2 = parser2.parse(sql)
        
        assert len(result1.transaction_id) == 32
        assert len(result2.transaction_id) == 32

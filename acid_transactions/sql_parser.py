"""SQL Parser for ACID Transaction Framework."""

import hashlib
import re
import time
from dataclasses import dataclass

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError

from .exceptions import SQLParserError


@dataclass
class ParsedInsertStatement:
    """A single parsed INSERT statement."""
    table: str           # Original table (e.g., "orders" or "mydb.orders")
    staging_table: str   # Staging table name with transaction hash
    staging_sql: str     # INSERT rewritten to target staging table


@dataclass
class ParsedTransaction:
    """Complete parsed transaction with all statements."""
    transaction_id: str
    statements: list[ParsedInsertStatement]


class SQLParser:
    """Parses and rewrites INSERT statements for staged transactions."""

    DIALECT = "clickhouse"

    def __init__(self, context: str = ""):
        """Initialize the SQL parser.
        
        Args:
            context: Optional context string for transaction ID uniqueness.
                     Can be anything: request ID, user agent, session ID, etc.
        """
        self._context = context

    def parse(self, sql: str) -> ParsedTransaction:
        """Parse a multi-statement SQL string into a ParsedTransaction.
        
        Args:
            sql: SQL string containing one or more INSERT statements.
            
        Returns:
            ParsedTransaction with transaction_id and parsed statements.
            
        Raises:
            SQLParserError: If parsing fails or non-INSERT statements found.
        """
        transaction_id = self._generate_transaction_id(sql)
        
        try:
            parsed = sqlglot.parse(sql, read=self.DIALECT)
        except ParseError as e:
            raise SQLParserError(f"SQL syntax error: {e}") from e

        if not parsed:
            raise SQLParserError("Empty SQL statement")

        # Split original SQL into individual statements
        original_statements = self._split_sql_statements(sql)
        
        statements = []
        stmt_idx = 0
        for stmt in parsed:
            if stmt is None:
                continue
            if not isinstance(stmt, exp.Insert):
                raise SQLParserError(
                    f"Only INSERT statements allowed, found: {stmt.key.upper()}"
                )
            
            # Get corresponding original SQL
            original_stmt_sql = original_statements[stmt_idx] if stmt_idx < len(original_statements) else ""
            statements.append(self._parse_insert(stmt, transaction_id, original_stmt_sql))
            stmt_idx += 1

        if not statements:
            raise SQLParserError("No valid INSERT statements found")

        return ParsedTransaction(transaction_id=transaction_id, statements=statements)

    def _split_sql_statements(self, sql: str) -> list[str]:
        """Split SQL string into individual statements."""
        statements = []
        current = []
        in_string = False
        string_char = None
        
        for char in sql:
            if char in ("'", '"') and not in_string:
                in_string = True
                string_char = char
            elif char == string_char and in_string:
                in_string = False
                string_char = None
            
            if char == ';' and not in_string:
                stmt = ''.join(current).strip()
                if stmt:
                    statements.append(stmt)
                current = []
            else:
                current.append(char)
        
        # Last statement without trailing semicolon
        stmt = ''.join(current).strip()
        if stmt:
            statements.append(stmt)
        
        return statements

    def _parse_insert(self, stmt: exp.Insert, transaction_id: str, original_sql: str) -> ParsedInsertStatement:
        """Parse a single INSERT expression."""
        table_expr = self._extract_table(stmt.this)
        original_table = table_expr.sql(dialect=self.DIALECT)
        
        # Build staging table name
        staging_table = self._make_staging_name(table_expr, transaction_id)
        
        # Rewrite using string replacement on original SQL
        staging_sql = self._rewrite_insert(original_table, staging_table, original_sql)

        return ParsedInsertStatement(
            table=original_table,
            staging_table=staging_table,
            staging_sql=staging_sql,
        )

    def _extract_table(self, expr: exp.Expression) -> exp.Table:
        """Extract Table from expression (handles Schema wrapper)."""
        if isinstance(expr, exp.Table):
            return expr
        if isinstance(expr, exp.Schema):
            return expr.this
        raise SQLParserError(f"Unexpected expression type: {type(expr)}")

    def _make_staging_name(self, table_expr: exp.Table, transaction_id: str) -> str:
        """Generate staging table name, preserving database prefix."""
        table_name = table_expr.name
        staging_name = f"{table_name}_stg_{transaction_id}"
        
        if table_expr.db:
            return f"{table_expr.db}.{staging_name}"
        return staging_name

    def _rewrite_insert(self, original_table: str, staging_table: str, original_sql: str) -> str:
        """Rewrite INSERT to target the staging table using string replacement.
        
        This preserves the original SQL formatting and avoids sqlglot dialect issues.
        """
        # Simple string replacement of table name after INSERT INTO
        pattern = rf"(INSERT\s+INTO\s+){re.escape(original_table)}\b"
        rewritten, count = re.subn(pattern, rf"\g<1>{staging_table}", original_sql, count=1, flags=re.IGNORECASE)
        
        if count == 0:
            # Fallback: direct replacement
            rewritten = original_sql.replace(f"INSERT INTO {original_table}", f"INSERT INTO {staging_table}", 1)
        
        return rewritten

    def _generate_transaction_id(self, sql: str) -> str:
        """Generate unique transaction ID from timestamp + context + sql."""
        timestamp_ns = time.time_ns()
        hash_input = f"{timestamp_ns}:{self._context}:{sql}"
        return hashlib.sha256(hash_input.encode()).hexdigest()[:32]

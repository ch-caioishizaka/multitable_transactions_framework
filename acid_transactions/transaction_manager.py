"""ACID Multi-Table Transaction Framework for ClickHouse."""

from dataclasses import dataclass, field

from .config import ConnectionConfig
from .sql_parser import SQLParser
from .schema_validator import SchemaValidator
from .executor import Executor, ExecutorConfig


@dataclass
class TransactionResult:
    """Result of a transaction execution."""
    success: bool
    transaction_id: str = ""
    rows_inserted: int = 0
    tables_affected: list[str] = field(default_factory=list)
    details: list[dict] = field(default_factory=list)
    error: str | None = None


class TransactionManager:
    """Manages ACID transactions across multiple ClickHouse tables.
    
    This is the main public interface for the framework. It orchestrates:
    1. SQL parsing and rewriting
    2. Schema validation
    3. Atomic execution via staging tables
    
    Example:
        config = ConnectionConfig(host="localhost", password="secret")
        
        with TransactionManager(config) as txn:
            result = txn.execute('''
                INSERT INTO orders (id, customer_id) VALUES (1, 100);
                INSERT INTO order_items (order_id, sku) VALUES (1, 'ABC');
            ''')
        
        if result.success:
            print(f"Inserted {result.rows_inserted} rows")
    """

    def __init__(self, config: ConnectionConfig, context: str = ""):
        """Initialize the transaction manager.
        
        Args:
            config: ClickHouse connection configuration.
            context: Optional context string for transaction ID uniqueness.
                     Can be anything: request ID, user agent, session ID, etc.
        """
        self._config = config
        self._context = context
        self._exec_config = ExecutorConfig()

    def execute(self, sql: str) -> TransactionResult:
        """Execute a multi-statement transaction atomically.
        
        Args:
            sql: SQL string containing one or more INSERT statements.
            
        Returns:
            TransactionResult with success status and details.
        """
        # 1. Parse SQL
        parser = SQLParser(context=self._context)
        try:
            parsed = parser.parse(sql)
        except Exception as e:
            return TransactionResult(
                success=False,
                error=f"Parse error: {e}",
            )
        
        # 2. Validate target tables
        try:
            with SchemaValidator(self._config) as validator:
                validator.validate(parsed)
        except Exception as e:
            return TransactionResult(
                success=False,
                transaction_id=parsed.transaction_id,
                tables_affected=[stmt.table for stmt in parsed.statements],
                error=f"Validation error: {e}",
            )
        
        # 3. Execute transaction
        with Executor(self._config, self._exec_config) as executor:
            result = executor.execute(parsed)
        
        # 4. Map ExecutionResult to TransactionResult
        return TransactionResult(
            success=result.success,
            transaction_id=result.transaction_id,
            rows_inserted=result.rows_inserted,
            tables_affected=result.tables_affected,
            details=result.details,
            error=result.error,
        )

    def __enter__(self) -> "TransactionManager":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        pass  # No resources to clean up at this level

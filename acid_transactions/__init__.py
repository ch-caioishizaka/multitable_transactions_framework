"""ACID Multi-Table Transaction Framework for ClickHouse."""

from .config import ConnectionConfig
from .transaction_manager import (
    TransactionManager,
    TransactionResult,
)
from .sql_parser import (
    SQLParser,
    ParsedInsertStatement,
    ParsedTransaction,
)
from .schema_validator import (
    SchemaValidator,
)
from .executor import (
    Executor,
    ExecutorConfig,
    ExecutionResult,
)
from .exceptions import (
    ACIDTransactionError,
    SQLParserError,
    ValidationError,
    ExecutionError,
    RollbackError,
    CommitError,
)

__version__ = "0.1.0"

__all__ = [
    # Config
    "ConnectionConfig",
    # Core
    "TransactionManager",
    "TransactionResult",
    # Parser
    "SQLParser",
    "ParsedInsertStatement",
    "ParsedTransaction",
    # Validator
    "SchemaValidator",
    # Executor
    "Executor",
    "ExecutorConfig",
    "ExecutionResult",
    # Exceptions
    "ACIDTransactionError",
    "SQLParserError",
    "ValidationError",
    "ExecutionError",
    "RollbackError",
    "CommitError",
]

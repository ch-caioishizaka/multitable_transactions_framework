"""Exceptions for ACID Transaction Framework."""


class ACIDTransactionError(Exception):
    """Base exception for all transaction errors."""
    pass


class SQLParserError(ACIDTransactionError):
    """Raised when SQL parsing fails."""
    pass


class ValidationError(ACIDTransactionError):
    """Raised when schema or data validation fails."""
    pass


class ExecutionError(ACIDTransactionError):
    """Raised when statement execution fails."""
    pass


class RollbackError(ACIDTransactionError):
    """Raised when rollback fails (critical state)."""
    pass


class CommitError(ACIDTransactionError):
    """Raised when commit/finalization fails."""
    pass

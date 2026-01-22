"""Executor for ACID Transaction Framework.

Handles the actual execution of transactions using the staging table pattern:
1. Create staging tables (clones of target tables)
2. Execute INSERTs against staging tables
3. Validate staging/target compatibility
4. Commit via MOVE PARTITION
5. Cleanup staging tables
"""

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Callable

import clickhouse_connect
from clickhouse_connect.driver import Client

from .config import ConnectionConfig
from .exceptions import ExecutionError, CommitError, RollbackError
from .schema_validator import SchemaValidator
from .sql_parser import ParsedTransaction, ParsedInsertStatement


@dataclass
class ExecutorConfig:
    """Configuration for transaction execution."""
    parallel_inserts: bool = False
    parallel_commits: bool = False
    max_workers: int = 4
    pre_commit_delay_seconds: float = 1.0


@dataclass
class ExecutionResult:
    """Result of transaction execution."""
    success: bool
    transaction_id: str
    rows_inserted: int = 0
    tables_affected: list[str] = field(default_factory=list)
    error: str | None = None
    details: list[dict] = field(default_factory=list)


class Executor:
    """Executes transactions using the staging table pattern.
    
    The execution flow:
    1. Create staging tables for each target table
    2. Execute rewritten INSERTs against staging tables
    3. Wait for parts to be visible (configurable delay)
    4. Validate staging/target compatibility for MOVE PARTITION
    5. Query system.parts for partitions in staging tables
    6. MOVE PARTITION from each staging table to target
    7. Cleanup (drop staging tables)
    
    On failure at any step, cleanup is attempted for all staging tables.
    """

    def __init__(self, conn_config: ConnectionConfig, exec_config: ExecutorConfig | None = None):
        self._conn_config = conn_config
        self._exec_config = exec_config or ExecutorConfig()
        self._clients: list[Client] = []
        self._primary_client: Client | None = None

    def execute(self, parsed: ParsedTransaction) -> ExecutionResult:
        """Execute a parsed transaction atomically.
        
        Args:
            parsed: ParsedTransaction from SQLParser.
            
        Returns:
            ExecutionResult with success status and details.
        """
        staging_tables_created: list[str] = []
        
        try:
            # Ensure we have a primary client
            self._ensure_primary_client()
            
            # Step 1: Create staging tables
            staging_tables_created = self._create_staging_tables(parsed)
            
            # Step 2: Execute INSERTs
            insert_results = self._execute_inserts(parsed)
            
            # Step 3: Wait for parts to be visible
            time.sleep(self._exec_config.pre_commit_delay_seconds)
            
            # Step 4: Validate staging/target compatibility
            self._validate_before_commit(parsed)
            
            # Step 5 & 6: Commit (query partitions + MOVE PARTITION)
            self._commit(parsed)
            
            # Step 7: Cleanup staging tables (success path)
            self._cleanup(staging_tables_created)
            
            # Build success result
            total_rows = sum(r.get("rows", 0) for r in insert_results)
            return ExecutionResult(
                success=True,
                transaction_id=parsed.transaction_id,
                rows_inserted=total_rows,
                tables_affected=[stmt.table for stmt in parsed.statements],
                details=insert_results,
            )
            
        except Exception as e:
            # Cleanup on failure
            self._cleanup(staging_tables_created)
            
            error_msg = str(e)
            if isinstance(e, (ExecutionError, CommitError)):
                error_msg = str(e)
            
            return ExecutionResult(
                success=False,
                transaction_id=parsed.transaction_id,
                error=error_msg,
                tables_affected=[stmt.table for stmt in parsed.statements],
            )

    def _ensure_primary_client(self) -> None:
        """Ensure the primary client is connected."""
        if self._primary_client is None:
            self._primary_client = self._create_client()

    def _create_client(self) -> Client:
        """Create a new ClickHouse client."""
        return clickhouse_connect.get_client(
            host=self._conn_config.host,
            port=self._conn_config.port,
            username=self._conn_config.username,
            password=self._conn_config.password,
            database=self._conn_config.database,
            secure=self._conn_config.secure,
        )

    def _get_client_pool(self, size: int) -> list[Client]:
        """Get or create a pool of clients for parallel operations."""
        # Reuse existing clients if possible
        while len(self._clients) < size:
            self._clients.append(self._create_client())
        return self._clients[:size]

    def _fully_qualify_table_name(self, table_name: str) -> str:
        """Ensure table name is fully qualified with database prefix.
        
        This ensures consistency across all operations (CREATE, INSERT, DROP).
        """
        if "." in table_name:
            return table_name
        return f"{self._conn_config.database}.{table_name}"

    def _create_staging_tables(self, parsed: ParsedTransaction) -> list[str]:
        """Create staging tables for all statements.
        
        Uses CREATE OR REPLACE TABLE ... AS ... to clone structure.
        This handles deduplication automatically when multiple INSERTs
        target the same table.
        
        Returns:
            List of unique fully-qualified staging table names created.
        """
        created = set()
        
        for stmt in parsed.statements:
            # Always use fully qualified names for consistency
            fq_staging_table = self._fully_qualify_table_name(stmt.staging_table)
            fq_target_table = self._fully_qualify_table_name(stmt.table)
            
            # Skip if already created (handles multiple INSERTs to same table)
            if fq_staging_table in created:
                continue
            
            sql = f"CREATE OR REPLACE TABLE {fq_staging_table} AS {fq_target_table}"
            try:
                self._primary_client.command(sql)
                created.add(fq_staging_table)
            except Exception as e:
                # Cleanup any tables we already created
                self._cleanup(list(created))
                raise ExecutionError(
                    f"Failed to create staging table {fq_staging_table}: {e}"
                ) from e
        
        return list(created)

    def _execute_inserts(self, parsed: ParsedTransaction) -> list[dict]:
        """Execute INSERT statements against staging tables.
        
        Returns:
            List of result dicts with table name and row count.
        """
        if self._exec_config.parallel_inserts and len(parsed.statements) > 1:
            return self._execute_inserts_parallel(parsed)
        return self._execute_inserts_sequential(parsed)

    def _rewrite_staging_sql_with_fq_name(self, stmt: ParsedInsertStatement) -> str:
        """Rewrite the staging SQL to use fully qualified table name."""
        fq_staging_table = self._fully_qualify_table_name(stmt.staging_table)
        
        # If the staging SQL already uses the staging table name, replace it
        # with the fully qualified version
        if stmt.staging_table in stmt.staging_sql and "." not in stmt.staging_table:
            return stmt.staging_sql.replace(
                f"INSERT INTO {stmt.staging_table}",
                f"INSERT INTO {fq_staging_table}",
                1
            )
        return stmt.staging_sql

    def _execute_inserts_sequential(self, parsed: ParsedTransaction) -> list[dict]:
        """Execute INSERTs sequentially using primary client."""
        results = []
        
        for stmt in parsed.statements:
            try:
                # Use fully qualified staging table name
                staging_sql = self._rewrite_staging_sql_with_fq_name(stmt)
                summary = self._primary_client.command(staging_sql)
                # command() returns summary with written_rows for INSERT
                rows = getattr(summary, 'written_rows', 0) if summary else 0
                results.append({
                    "table": stmt.table,
                    "staging_table": self._fully_qualify_table_name(stmt.staging_table),
                    "rows": rows,
                })
            except Exception as e:
                raise ExecutionError(
                    f"Failed to execute INSERT for {stmt.table}: {e}"
                ) from e
        
        return results

    def _execute_inserts_parallel(self, parsed: ParsedTransaction) -> list[dict]:
        """Execute INSERTs in parallel using client pool."""
        num_workers = min(self._exec_config.max_workers, len(parsed.statements))
        clients = self._get_client_pool(num_workers)
        results = []
        errors = []
        
        def execute_one(client: Client, stmt: ParsedInsertStatement) -> dict:
            staging_sql = self._rewrite_staging_sql_with_fq_name(stmt)
            summary = client.command(staging_sql)
            rows = getattr(summary, 'written_rows', 0) if summary else 0
            return {
                "table": stmt.table,
                "staging_table": self._fully_qualify_table_name(stmt.staging_table),
                "rows": rows,
            }
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            # Submit all tasks, cycling through clients
            futures = {}
            for i, stmt in enumerate(parsed.statements):
                client = clients[i % num_workers]
                future = executor.submit(execute_one, client, stmt)
                futures[future] = stmt
            
            # Collect results
            for future in as_completed(futures):
                stmt = futures[future]
                try:
                    result = future.result()
                    results.append(result)
                except Exception as e:
                    errors.append(f"{stmt.table}: {e}")
        
        if errors:
            raise ExecutionError(
                f"Failed to execute INSERTs: {'; '.join(errors)}"
            )
        
        return results

    def _validate_before_commit(self, parsed: ParsedTransaction) -> None:
        """Validate staging/target compatibility before MOVE PARTITION."""
        validator = SchemaValidator(self._conn_config)
        try:
            for stmt in self._get_unique_staging_mappings(parsed):
                fq_staging = self._fully_qualify_table_name(stmt.staging_table)
                fq_target = self._fully_qualify_table_name(stmt.table)
                validator.validate_staging_compatibility(fq_staging, fq_target)
        finally:
            validator.close()

    def _commit(self, parsed: ParsedTransaction) -> None:
        """Commit transaction by moving partitions from staging to target.
        
        For each staging table:
        1. Query system.parts to find all partitions
        2. MOVE PARTITION for each partition to target table
        """
        if self._exec_config.parallel_commits and len(parsed.statements) > 1:
            self._commit_parallel(parsed)
        else:
            self._commit_sequential(parsed)

    def _get_unique_staging_mappings(self, parsed: ParsedTransaction) -> list[ParsedInsertStatement]:
        """Get deduplicated list of staging table to target table mappings."""
        seen = set()
        unique = []
        for stmt in parsed.statements:
            fq_staging = self._fully_qualify_table_name(stmt.staging_table)
            if fq_staging not in seen:
                seen.add(fq_staging)
                unique.append(stmt)
        return unique

    def _commit_sequential(self, parsed: ParsedTransaction) -> None:
        """Commit partitions sequentially."""
        for stmt in self._get_unique_staging_mappings(parsed):
            self._move_partitions(self._primary_client, stmt)

    def _commit_parallel(self, parsed: ParsedTransaction) -> None:
        """Commit partitions in parallel using client pool."""
        unique_stmts = self._get_unique_staging_mappings(parsed)
        
        num_workers = min(self._exec_config.max_workers, len(unique_stmts))
        clients = self._get_client_pool(num_workers)
        errors = []
        
        with ThreadPoolExecutor(max_workers=num_workers) as executor:
            futures = {}
            for i, stmt in enumerate(unique_stmts):
                client = clients[i % num_workers]
                future = executor.submit(self._move_partitions, client, stmt)
                futures[future] = stmt
            
            for future in as_completed(futures):
                stmt = futures[future]
                try:
                    future.result()
                except Exception as e:
                    errors.append(f"{stmt.table}: {e}")
        
        if errors:
            raise CommitError(
                f"Failed to commit partitions: {'; '.join(errors)}. "
                "WARNING: Transaction may be in partial state."
            )

    def _move_partitions(self, client: Client, stmt: ParsedInsertStatement) -> None:
        """Move all partitions from staging table to target table.
        
        Args:
            client: ClickHouse client to use.
            stmt: The parsed statement with staging and target table info.
        """
        # Always use fully qualified names
        fq_staging = self._fully_qualify_table_name(stmt.staging_table)
        fq_target = self._fully_qualify_table_name(stmt.table)
        
        # Extract database and table name for system.parts query
        db, table = self._parse_table_name(fq_staging)
        
        # Query system.parts for all partitions in staging table
        query = f"""
            SELECT DISTINCT partition
            FROM system.parts
            WHERE database = '{db}' AND table = '{table}' AND active
        """
        
        try:
            result = client.query(query)
            partitions = [row[0] for row in result.result_rows]
        except Exception as e:
            raise CommitError(
                f"Failed to query partitions for {fq_staging}: {e}"
            ) from e
        
        # Move each partition
        for partition in partitions:
            # Handle non-partitioned tables: partition value is "tuple()" 
            # which requires special syntax (no quotes)
            if partition == "tuple()":
                partition_expr = "tuple()"
            else:
                partition_expr = f"'{partition}'"
            
            move_sql = f"""
                ALTER TABLE {fq_staging}
                MOVE PARTITION {partition_expr} TO TABLE {fq_target}
            """
            try:
                client.command(move_sql)
            except Exception as e:
                raise CommitError(
                    f"Failed to move partition '{partition}' from "
                    f"{fq_staging} to {fq_target}: {e}"
                ) from e

    def _parse_table_name(self, full_name: str) -> tuple[str, str]:
        """Parse database.table into (database, table).
        
        If no database prefix, uses the connection's default database.
        """
        if "." in full_name:
            parts = full_name.split(".", 1)
            return parts[0], parts[1]
        return self._conn_config.database, full_name

    def _cleanup(self, staging_tables: list[str]) -> None:
        """Drop staging tables (best effort).
        
        This is called both on success (to clean up after commit)
        and on failure (to rollback).
        
        Args:
            staging_tables: List of fully-qualified staging table names to drop.
        """
        if not staging_tables:
            return
            
        # Ensure we have a client
        if self._primary_client is None:
            try:
                self._ensure_primary_client()
            except Exception:
                # Can't connect - nothing we can do
                return
        
        for table in staging_tables:
            # Table names should already be fully qualified from _create_staging_tables
            # but ensure consistency just in case
            fq_table = self._fully_qualify_table_name(table) if "." not in table else table
            try:
                self._primary_client.command(f"DROP TABLE IF EXISTS {fq_table}")
            except Exception:
                # Best effort - log and continue
                # In production, we'd want proper logging here
                pass

    def close(self) -> None:
        """Close all client connections."""
        for client in self._clients:
            try:
                client.close()
            except Exception:
                pass
        self._clients.clear()
        
        if self._primary_client:
            try:
                self._primary_client.close()
            except Exception:
                pass
            self._primary_client = None

    def __enter__(self) -> "Executor":
        self._ensure_primary_client()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
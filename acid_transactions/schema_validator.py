"""Schema Validator for ACID Transaction Framework.

Lightweight pre-flight checks to fail fast before any real work.
"""

import re

import clickhouse_connect
from clickhouse_connect.driver import Client

from .config import ConnectionConfig
from .exceptions import ValidationError
from .sql_parser import ParsedTransaction


class SchemaValidator:
    """Validates target tables before transaction execution.
    
    Performs quick checks to avoid wasted work:
    1. Verify target tables exist
    2. Verify tables use MergeTree-family engines (required for MOVE PARTITION)
    3. Verify staging/target compatibility for MOVE PARTITION
    
    Uses SHOW CREATE TABLE which:
    - Fails immediately if table doesn't exist
    - Returns full DDL including ENGINE clause
    - Handles database.table notation automatically
    """

    # Pattern to extract engine from CREATE TABLE statement
    _ENGINE_PATTERN = re.compile(r"ENGINE\s*=\s*(\w+)", re.IGNORECASE)
    
    # Pattern to extract PARTITION BY clause
    _PARTITION_BY_PATTERN = re.compile(
        r"PARTITION\s+BY\s+(.+?)(?=\s+ORDER\s+BY|\s+PRIMARY\s+KEY|\s+SETTINGS|\s*$)",
        re.IGNORECASE | re.DOTALL
    )
    
    # Pattern to extract ORDER BY clause
    _ORDER_BY_PATTERN = re.compile(
        r"ORDER\s+BY\s+(.+?)(?=\s+PRIMARY\s+KEY|\s+SETTINGS|\s+PARTITION\s+BY|\s*$)",
        re.IGNORECASE | re.DOTALL
    )
    
    # Pattern to extract PRIMARY KEY clause
    _PRIMARY_KEY_PATTERN = re.compile(
        r"PRIMARY\s+KEY\s+(.+?)(?=\s+SETTINGS|\s+ORDER\s+BY|\s+PARTITION\s+BY|\s*$)",
        re.IGNORECASE | re.DOTALL
    )

    def __init__(self, conn_config: ConnectionConfig):
        """Initialize the schema validator.
        
        Args:
            conn_config: ClickHouse connection configuration.
        """
        self._conn_config = conn_config
        self._client: Client | None = None

    def _get_client(self) -> Client:
        """Get or create the ClickHouse client."""
        if self._client is None:
            self._client = clickhouse_connect.get_client(
                host=self._conn_config.host,
                port=self._conn_config.port,
                username=self._conn_config.username,
                password=self._conn_config.password,
                database=self._conn_config.database,
                secure=self._conn_config.secure,
            )
        return self._client

    def close(self) -> None:
        """Close the client connection."""
        if self._client:
            self._client.close()
            self._client = None

    def __enter__(self) -> "SchemaValidator":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def validate(self, parsed: ParsedTransaction) -> None:
        """Validate all tables in a parsed transaction.
        
        Args:
            parsed: The parsed transaction from SQLParser.
            
        Raises:
            ValidationError: If any target table doesn't exist or
                            uses an incompatible engine.
        """
        for stmt in parsed.statements:
            create_sql = self._get_create_table(stmt.table)
            engine = self._extract_engine(create_sql)
            
            if "mergetree" not in engine.lower():
                raise ValidationError(
                    f"Table {stmt.table} uses engine '{engine}'. "
                    "Only MergeTree-family engines support MOVE PARTITION."
                )

    def validate_staging_compatibility(
        self, staging_table: str, target_table: str
    ) -> None:
        """Validate that staging table is compatible with target for MOVE PARTITION.
        
        MOVE PARTITION requires matching:
        - Engine family
        - Partition key
        - Order by key
        - Primary key (if specified)
        
        Args:
            staging_table: Name of the staging table.
            target_table: Name of the target table.
            
        Raises:
            ValidationError: If tables are not compatible for MOVE PARTITION.
        """
        staging_ddl = self._get_create_table(staging_table)
        target_ddl = self._get_create_table(target_table)
        
        # Extract and compare engines (must be same family)
        staging_engine = self._extract_engine(staging_ddl)
        target_engine = self._extract_engine(target_ddl)
        
        if not self._engines_compatible(staging_engine, target_engine):
            raise ValidationError(
                f"Engine mismatch: staging uses '{staging_engine}', "
                f"target uses '{target_engine}'. "
                "MOVE PARTITION requires compatible engine families."
            )
        
        # Extract and compare partition keys
        staging_partition = self._extract_partition_by(staging_ddl)
        target_partition = self._extract_partition_by(target_ddl)
        
        if self._normalize_clause(staging_partition) != self._normalize_clause(target_partition):
            raise ValidationError(
                f"PARTITION BY mismatch: staging has '{staging_partition}', "
                f"target has '{target_partition}'. "
                "MOVE PARTITION requires identical partition keys."
            )
        
        # Extract and compare order by keys
        staging_order = self._extract_order_by(staging_ddl)
        target_order = self._extract_order_by(target_ddl)
        
        if self._normalize_clause(staging_order) != self._normalize_clause(target_order):
            raise ValidationError(
                f"ORDER BY mismatch: staging has '{staging_order}', "
                f"target has '{target_order}'. "
                "MOVE PARTITION requires identical sorting keys."
            )
        
        # Extract and compare primary keys (if present)
        staging_pk = self._extract_primary_key(staging_ddl)
        target_pk = self._extract_primary_key(target_ddl)
        
        if self._normalize_clause(staging_pk) != self._normalize_clause(target_pk):
            raise ValidationError(
                f"PRIMARY KEY mismatch: staging has '{staging_pk}', "
                f"target has '{target_pk}'. "
                "MOVE PARTITION requires identical primary keys."
            )

    def _get_create_table(self, table: str) -> str:
        """Get CREATE TABLE statement for a table.
        
        Args:
            table: Table name (e.g., "orders" or "mydb.orders").
            
        Returns:
            The CREATE TABLE statement.
            
        Raises:
            ValidationError: If table does not exist.
        """
        try:
            result = self._get_client().query(f"SHOW CREATE TABLE {table}")
            return result.result_rows[0][0]
        except Exception as e:
            # ClickHouse raises an exception if table doesn't exist
            raise ValidationError(f"Table does not exist: {table}") from e

    def _extract_engine(self, create_sql: str) -> str:
        """Extract engine name from CREATE TABLE statement.
        
        Args:
            create_sql: The CREATE TABLE statement.
            
        Returns:
            Engine name (e.g., "MergeTree", "ReplacingMergeTree").
            
        Raises:
            ValidationError: If ENGINE clause not found.
        """
        match = self._ENGINE_PATTERN.search(create_sql)
        if not match:
            raise ValidationError(
                f"Could not determine engine from CREATE TABLE statement"
            )
        return match.group(1)

    def _extract_partition_by(self, create_sql: str) -> str | None:
        """Extract PARTITION BY clause from CREATE TABLE statement.
        
        Returns:
            Partition key expression, or None if not partitioned.
        """
        match = self._PARTITION_BY_PATTERN.search(create_sql)
        return match.group(1).strip() if match else None

    def _extract_order_by(self, create_sql: str) -> str | None:
        """Extract ORDER BY clause from CREATE TABLE statement.
        
        Returns:
            Order by key expression, or None if not specified.
        """
        match = self._ORDER_BY_PATTERN.search(create_sql)
        return match.group(1).strip() if match else None

    def _extract_primary_key(self, create_sql: str) -> str | None:
        """Extract PRIMARY KEY clause from CREATE TABLE statement.
        
        Returns:
            Primary key expression, or None if not specified.
        """
        match = self._PRIMARY_KEY_PATTERN.search(create_sql)
        return match.group(1).strip() if match else None

    def _normalize_clause(self, clause: str | None) -> str | None:
        """Normalize a clause for comparison.
        
        Removes extra whitespace, including around parentheses and commas,
        to handle formatting differences like:
        - "( id,  created_at )" vs "(id, created_at)"
        - "id,  name" vs "id, name"
        """
        if clause is None:
            return None
        # Remove all whitespace first, then add canonical spacing
        normalized = clause.replace(" ", "").replace("\t", "").replace("\n", "")
        # Add single space after commas for readability (optional but consistent)
        normalized = normalized.replace(",", ", ")
        return normalized

    def _engines_compatible(self, engine1: str, engine2: str) -> bool:
        """Check if two engines are compatible for MOVE PARTITION.
        
        Compatible means same base engine family. For example:
        - MergeTree and MergeTree: compatible
        - ReplicatedMergeTree and MergeTree: compatible (same family)
        - SharedMergeTree and MergeTree: compatible
        - MergeTree and Memory: NOT compatible
        """
        # Normalize to lowercase for comparison
        e1, e2 = engine1.lower(), engine2.lower()
        
        # Both must be MergeTree family
        if "mergetree" not in e1 or "mergetree" not in e2:
            return False
        
        # Extract base type (e.g., "replacing" from "ReplacingMergeTree")
        def get_base_type(engine: str) -> str:
            engine = engine.lower()
            # Remove prefixes like "replicated", "shared"
            for prefix in ["replicated", "shared"]:
                engine = engine.replace(prefix, "")
            return engine
        
        return get_base_type(e1) == get_base_type(e2)

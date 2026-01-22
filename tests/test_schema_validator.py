"""Tests for SchemaValidator."""

import pytest
from unittest.mock import Mock, patch

from acid_transactions.schema_validator import SchemaValidator
from acid_transactions.sql_parser import ParsedInsertStatement, ParsedTransaction
from acid_transactions.config import ConnectionConfig
from acid_transactions.exceptions import ValidationError


def _create_ddl(
    engine: str,
    partition_by: str | None = None,
    order_by: str = "id",
    primary_key: str | None = None,
) -> str:
    """Helper to create a mock CREATE TABLE statement."""
    ddl = f"""
        CREATE TABLE default.orders
        (
            `id` UInt64,
            `total` Decimal(10, 2)
        )
        ENGINE = {engine}
    """
    if partition_by:
        ddl += f"\n        PARTITION BY {partition_by}"
    ddl += f"\n        ORDER BY {order_by}"
    if primary_key:
        ddl += f"\n        PRIMARY KEY {primary_key}"
    return ddl


class TestSchemaValidator:
    """Test suite for SchemaValidator."""

    @pytest.fixture
    def conn_config(self):
        """Create a ConnectionConfig for testing."""
        return ConnectionConfig(
            host="localhost",
            port=8443,
            username="default",
            password="",
            database="default",
        )

    @pytest.fixture
    def mock_client(self):
        """Create a mock ClickHouse client."""
        return Mock()

    @pytest.fixture
    def validator(self, conn_config, mock_client):
        """Create a SchemaValidator with mock client."""
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client  # Inject mock directly
            yield validator

    @pytest.fixture
    def sample_transaction(self):
        """Create a sample parsed transaction."""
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

    # --- Table Existence ---

    def test_raises_on_missing_table(self, validator, mock_client, sample_transaction):
        """Test validate() raises ValidationError for missing tables."""
        mock_client.query.side_effect = Exception("Table default.orders doesn't exist")
        
        with pytest.raises(ValidationError, match="does not exist"):
            validator.validate(sample_transaction)

    def test_passes_for_existing_mergetree_table(self, validator, mock_client, sample_transaction):
        """Test validate() passes for existing MergeTree table."""
        mock_client.query.return_value = Mock(result_rows=[(_create_ddl("MergeTree"),)])
        
        # Should not raise
        validator.validate(sample_transaction)

    # --- Engine Validation ---

    def test_accepts_mergetree_variants(self, validator, mock_client, sample_transaction):
        """Test that all MergeTree variants are accepted."""
        engines = [
            "MergeTree",
            "ReplacingMergeTree",
            "SummingMergeTree",
            "AggregatingMergeTree",
            "CollapsingMergeTree",
            "VersionedCollapsingMergeTree",
            "GraphiteMergeTree",
            "ReplicatedMergeTree",
            "ReplicatedReplacingMergeTree",
            "SharedMergeTree",
            "SharedReplacingMergeTree",
        ]
        
        for engine in engines:
            mock_client.query.return_value = Mock(result_rows=[(_create_ddl(engine),)])
            # Should not raise
            validator.validate(sample_transaction)

    def test_rejects_non_mergetree_engines(self, validator, mock_client, sample_transaction):
        """Test that non-MergeTree engines are rejected."""
        non_mergetree_engines = ["Memory", "Log", "TinyLog", "Null", "Kafka"]
        
        for engine in non_mergetree_engines:
            mock_client.query.return_value = Mock(result_rows=[(_create_ddl(engine),)])
            
            with pytest.raises(ValidationError, match="MergeTree-family"):
                validator.validate(sample_transaction)

    def test_engine_check_is_case_insensitive(self, validator, mock_client, sample_transaction):
        """Test that engine check works regardless of case."""
        # The regex is case-insensitive, so ENGINE = mergetree should work
        for engine in ["MergeTree", "MERGETREE", "Mergetree"]:
            mock_client.query.return_value = Mock(result_rows=[(_create_ddl(engine),)])
            # Should not raise
            validator.validate(sample_transaction)

    # --- Multiple Tables ---

    def test_validates_multiple_tables(self, conn_config, mock_client):
        """Test validation with multiple tables."""
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client
            
            parsed = ParsedTransaction(
                transaction_id="txn123",
                statements=[
                    ParsedInsertStatement(table="orders", staging_table="...", staging_sql="..."),
                    ParsedInsertStatement(table="items", staging_table="...", staging_sql="..."),
                ],
            )
            
            mock_client.query.return_value = Mock(result_rows=[(_create_ddl("MergeTree"),)])
            
            # Should not raise
            validator.validate(parsed)
            
            # Should have called SHOW CREATE TABLE twice
            assert mock_client.query.call_count == 2

    def test_fails_fast_on_missing_table(self, conn_config, mock_client):
        """Test validation stops at first missing table."""
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client
            
            parsed = ParsedTransaction(
                transaction_id="txn123",
                statements=[
                    ParsedInsertStatement(table="orders", staging_table="...", staging_sql="..."),
                    ParsedInsertStatement(table="missing", staging_table="...", staging_sql="..."),
                ],
            )
            
            mock_client.query.side_effect = [
                Mock(result_rows=[(_create_ddl("MergeTree"),)]),  # orders OK
                Exception("Table missing doesn't exist"),         # missing fails
            ]
            
            with pytest.raises(ValidationError, match="does not exist.*missing"):
                validator.validate(parsed)

    def test_fails_on_wrong_engine_mid_transaction(self, conn_config, mock_client):
        """Test validation catches wrong engine in middle of transaction."""
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client
            
            parsed = ParsedTransaction(
                transaction_id="txn123",
                statements=[
                    ParsedInsertStatement(table="orders", staging_table="...", staging_sql="..."),
                    ParsedInsertStatement(table="cache", staging_table="...", staging_sql="..."),
                ],
            )
            
            mock_client.query.side_effect = [
                Mock(result_rows=[(_create_ddl("MergeTree"),)]),  # orders OK
                Mock(result_rows=[(_create_ddl("Memory"),)]),     # cache - wrong engine
            ]
            
            with pytest.raises(ValidationError, match="cache.*Memory.*MergeTree"):
                validator.validate(parsed)

    # --- Table Names ---

    def test_handles_simple_table_name(self, validator, mock_client, sample_transaction):
        """Test validation with simple table name."""
        mock_client.query.return_value = Mock(result_rows=[(_create_ddl("MergeTree"),)])
        
        validator.validate(sample_transaction)
        
        # Should pass table name directly to SHOW CREATE TABLE
        mock_client.query.assert_called_with("SHOW CREATE TABLE orders")

    def test_handles_database_prefixed_table(self, conn_config, mock_client):
        """Test validation with database.table notation."""
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client
            
            parsed = ParsedTransaction(
                transaction_id="txn123",
                statements=[
                    ParsedInsertStatement(
                        table="mydb.orders",
                        staging_table="mydb.orders_stg_txn123",
                        staging_sql="...",
                    ),
                ],
            )
            
            mock_client.query.return_value = Mock(result_rows=[(_create_ddl("SharedMergeTree"),)])
            
            validator.validate(parsed)
            
            # Should pass full name to SHOW CREATE TABLE
            mock_client.query.assert_called_with("SHOW CREATE TABLE mydb.orders")

    # --- Edge Cases ---

    def test_empty_transaction(self, conn_config, mock_client):
        """Test validation of transaction with no statements."""
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client
            
            parsed = ParsedTransaction(transaction_id="empty", statements=[])
            
            validator.validate(parsed)
            mock_client.query.assert_not_called()

    # --- Engine Extraction ---

    def test_extract_engine_from_ddl(self, conn_config):
        """Test engine extraction from various DDL formats."""
        with patch("acid_transactions.schema_validator.clickhouse_connect"):
            validator = SchemaValidator(conn_config)
            
            test_cases = [
                ("ENGINE = MergeTree", "MergeTree"),
                ("ENGINE=ReplacingMergeTree", "ReplacingMergeTree"),
                ("ENGINE  =  SharedMergeTree", "SharedMergeTree"),
                ("engine = MergeTree", "MergeTree"),
            ]
            
            for ddl, expected in test_cases:
                full_ddl = f"CREATE TABLE t (id UInt64) {ddl} ORDER BY id"
                assert validator._extract_engine(full_ddl) == expected

    def test_extract_engine_raises_if_not_found(self, conn_config):
        """Test that missing ENGINE clause raises ValidationError."""
        with patch("acid_transactions.schema_validator.clickhouse_connect"):
            validator = SchemaValidator(conn_config)
            ddl = "CREATE TABLE t (id UInt64)"
            
            with pytest.raises(ValidationError, match="Could not determine engine"):
                validator._extract_engine(ddl)


class TestStagingCompatibility:
    """Test suite for staging table compatibility validation."""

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
    def mock_client(self):
        return Mock()

    @pytest.fixture
    def validator(self, conn_config, mock_client):
        with patch("acid_transactions.schema_validator.clickhouse_connect") as mock_cc:
            mock_cc.get_client.return_value = mock_client
            validator = SchemaValidator(conn_config)
            validator._client = mock_client
            yield validator

    # --- Compatible Tables ---

    def test_compatible_tables_pass(self, validator, mock_client):
        """Test that identical schemas pass validation."""
        ddl = _create_ddl("MergeTree", partition_by="toYYYYMM(created_at)", order_by="id")
        mock_client.query.return_value = Mock(result_rows=[(ddl,)])
        
        # Should not raise
        validator.validate_staging_compatibility("orders_stg_123", "orders")

    def test_compatible_with_primary_key(self, validator, mock_client):
        """Test compatibility when both have matching primary keys."""
        ddl = _create_ddl(
            "MergeTree",
            partition_by="toYYYYMM(created_at)",
            order_by="(id, created_at)",
            primary_key="id",
        )
        mock_client.query.return_value = Mock(result_rows=[(ddl,)])
        
        validator.validate_staging_compatibility("staging", "target")

    def test_compatible_without_partition(self, validator, mock_client):
        """Test compatibility when neither has PARTITION BY."""
        ddl = _create_ddl("MergeTree", order_by="id")
        mock_client.query.return_value = Mock(result_rows=[(ddl,)])
        
        validator.validate_staging_compatibility("staging", "target")

    # --- Engine Compatibility ---

    def test_same_engine_compatible(self, validator, mock_client):
        """Test that identical engines are compatible."""
        ddl = _create_ddl("MergeTree", order_by="id")
        mock_client.query.return_value = Mock(result_rows=[(ddl,)])
        
        validator.validate_staging_compatibility("staging", "target")

    def test_replicated_and_non_replicated_compatible(self, validator, mock_client):
        """Test that Replicated and non-Replicated variants are compatible."""
        staging_ddl = _create_ddl("MergeTree", order_by="id")
        target_ddl = _create_ddl("ReplicatedMergeTree", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        validator.validate_staging_compatibility("staging", "target")

    def test_shared_and_non_shared_compatible(self, validator, mock_client):
        """Test that Shared and non-Shared variants are compatible."""
        staging_ddl = _create_ddl("MergeTree", order_by="id")
        target_ddl = _create_ddl("SharedMergeTree", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        validator.validate_staging_compatibility("staging", "target")

    def test_replacing_mergetree_variants_compatible(self, validator, mock_client):
        """Test that ReplacingMergeTree variants are compatible with each other."""
        staging_ddl = _create_ddl("ReplacingMergeTree", order_by="id")
        target_ddl = _create_ddl("SharedReplacingMergeTree", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        validator.validate_staging_compatibility("staging", "target")

    def test_different_mergetree_types_incompatible(self, validator, mock_client):
        """Test that different MergeTree types are incompatible."""
        staging_ddl = _create_ddl("MergeTree", order_by="id")
        target_ddl = _create_ddl("ReplacingMergeTree", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="Engine mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    def test_non_mergetree_incompatible(self, validator, mock_client):
        """Test that non-MergeTree engines are incompatible."""
        staging_ddl = _create_ddl("MergeTree", order_by="id")
        target_ddl = _create_ddl("Memory", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="Engine mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    # --- Partition Key Compatibility ---

    def test_partition_key_mismatch_fails(self, validator, mock_client):
        """Test that different partition keys fail."""
        staging_ddl = _create_ddl("MergeTree", partition_by="toYYYYMM(created_at)", order_by="id")
        target_ddl = _create_ddl("MergeTree", partition_by="toYYYYMMDD(created_at)", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="PARTITION BY mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    def test_one_partitioned_one_not_fails(self, validator, mock_client):
        """Test that one partitioned and one not fails."""
        staging_ddl = _create_ddl("MergeTree", partition_by="toYYYYMM(created_at)", order_by="id")
        target_ddl = _create_ddl("MergeTree", order_by="id")  # No partition
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="PARTITION BY mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    # --- Order By Compatibility ---

    def test_order_by_mismatch_fails(self, validator, mock_client):
        """Test that different ORDER BY keys fail."""
        staging_ddl = _create_ddl("MergeTree", order_by="id")
        target_ddl = _create_ddl("MergeTree", order_by="(id, created_at)")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="ORDER BY mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    # --- Primary Key Compatibility ---

    def test_primary_key_mismatch_fails(self, validator, mock_client):
        """Test that different PRIMARY KEYs fail."""
        staging_ddl = _create_ddl("MergeTree", order_by="(id, ts)", primary_key="id")
        target_ddl = _create_ddl("MergeTree", order_by="(id, ts)", primary_key="(id, ts)")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="PRIMARY KEY mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    def test_one_has_primary_key_one_not_fails(self, validator, mock_client):
        """Test that one with PRIMARY KEY and one without fails."""
        staging_ddl = _create_ddl("MergeTree", order_by="id", primary_key="id")
        target_ddl = _create_ddl("MergeTree", order_by="id")  # No explicit PK
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        with pytest.raises(ValidationError, match="PRIMARY KEY mismatch"):
            validator.validate_staging_compatibility("staging", "target")

    # --- Whitespace Normalization ---

    def test_whitespace_differences_ignored(self, validator, mock_client):
        """Test that whitespace differences in clauses are normalized."""
        staging_ddl = _create_ddl("MergeTree", order_by="( id,  created_at )")
        target_ddl = _create_ddl("MergeTree", order_by="(id, created_at)")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Mock(result_rows=[(target_ddl,)]),
        ]
        
        # Should pass - whitespace is normalized
        validator.validate_staging_compatibility("staging", "target")

    # --- Error Handling ---

    def test_staging_table_not_found(self, validator, mock_client):
        """Test error when staging table doesn't exist."""
        mock_client.query.side_effect = Exception("Table staging doesn't exist")
        
        with pytest.raises(ValidationError, match="does not exist"):
            validator.validate_staging_compatibility("staging", "target")

    def test_target_table_not_found(self, validator, mock_client):
        """Test error when target table doesn't exist."""
        staging_ddl = _create_ddl("MergeTree", order_by="id")
        
        mock_client.query.side_effect = [
            Mock(result_rows=[(staging_ddl,)]),
            Exception("Table target doesn't exist"),
        ]
        
        with pytest.raises(ValidationError, match="does not exist"):
            validator.validate_staging_compatibility("staging", "target")


class TestEngineCompatibility:
    """Test suite for _engines_compatible method."""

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
    def validator(self, conn_config):
        with patch("acid_transactions.schema_validator.clickhouse_connect"):
            return SchemaValidator(conn_config)

    def test_identical_engines(self, validator):
        assert validator._engines_compatible("MergeTree", "MergeTree") is True

    def test_replicated_variant(self, validator):
        assert validator._engines_compatible("MergeTree", "ReplicatedMergeTree") is True
        assert validator._engines_compatible("ReplicatedMergeTree", "MergeTree") is True

    def test_shared_variant(self, validator):
        assert validator._engines_compatible("MergeTree", "SharedMergeTree") is True
        assert validator._engines_compatible("SharedMergeTree", "MergeTree") is True

    def test_shared_replicated_variant(self, validator):
        assert validator._engines_compatible("MergeTree", "SharedReplicatedMergeTree") is True

    def test_replacing_mergetree_variants(self, validator):
        assert validator._engines_compatible("ReplacingMergeTree", "ReplacingMergeTree") is True
        assert validator._engines_compatible("ReplacingMergeTree", "ReplicatedReplacingMergeTree") is True
        assert validator._engines_compatible("ReplacingMergeTree", "SharedReplacingMergeTree") is True

    def test_different_base_types_incompatible(self, validator):
        assert validator._engines_compatible("MergeTree", "ReplacingMergeTree") is False
        assert validator._engines_compatible("SummingMergeTree", "AggregatingMergeTree") is False

    def test_non_mergetree_incompatible(self, validator):
        assert validator._engines_compatible("MergeTree", "Memory") is False
        assert validator._engines_compatible("Log", "MergeTree") is False
        assert validator._engines_compatible("Memory", "Log") is False

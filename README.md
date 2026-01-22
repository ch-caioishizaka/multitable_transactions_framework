# ACID-like Multi-Table Transaction Framework for ClickHouse

A Python framework for executing multi-table INSERT operations with ACID-like guarantees on ClickHouse Cloud (SharedMergeTree).

## Overview

ClickHouse Cloud doesn't natively support `BEGIN TRANSACTION` / `COMMIT` / `ROLLBACK` syntax. This framework implements a transaction coordination layer using **staging tables** and **MOVE PARTITION** to provide atomic multi-table inserts.

```python
from acid_transactions import TransactionManager, ConnectionConfig

config = ConnectionConfig(
    host="your-instance.clickhouse.cloud",
    password="your-password"
)

with TransactionManager(config, context="order-creation-req-12345") as txn:
    result = txn.execute("""
        INSERT INTO orders (id, customer_id, total) VALUES (1, 100, 99.99);
        INSERT INTO order_items (order_id, product_id, qty) VALUES (1, 'SKU-001', 2);
        INSERT INTO inventory (product_id, delta) VALUES ('SKU-001', -2);
    """)

if result.success:
    print(f"Inserted {result.rows_inserted} rows across {len(result.tables_affected)} tables")
else:
    print(f"Transaction failed: {result.error}")
```

## ACID-like Guarantees

| Property | How It's Achieved |
|----------|-------------------|
| **Atomicity** | All inserts go to staging tables first. Only after all succeed do we MOVE PARTITION to targets. On failure, staging tables are dropped. |
| **Consistency** | Schema validation before execution ensures all target tables exist and use compatible engines. |
| **Isolation** | Each transaction uses uniquely-named staging tables (with transaction ID suffix). |
| **Durability** | Data is only considered committed after MOVE PARTITION completes successfully. |

### Important Limitation

Once the commit phase begins (MOVE PARTITION operations), **there is no rollback**. If a target table's schema changes during the commit phase, or if a MOVE PARTITION fails partway through a multi-table transaction, the system may end up in a partial state.

This is an edge case but worth understanding: the framework guarantees atomicity *up until* the commit phase starts. During commit, failures are reported but cannot be automatically reversed.

## Installation

```bash
# Clone the repository
git clone https://github.com/your-org/multitable_transactions_framework.git
cd multitable_transactions_framework

# Install dependencies
pip install -r requirements.txt
```

### Requirements

- Python 3.10+
- ClickHouse Cloud with SharedMergeTree tables
- [Permissions](#required-permissions) on the target tables and databases

## Quick Start

### 1. Configure Connection

```python
from acid_transactions import ConnectionConfig

config = ConnectionConfig(
    host="your-instance.clickhouse.cloud",
    port=8443,              # Default for ClickHouse Cloud
    username="default",
    password="your-password",
    database="default",
    secure=True
)
```

### 2. Execute Transactions

The `context` parameter is used to ensure transaction uniqueness. It's combined with a timestamp and the SQL content to generate a unique transaction ID. You can pass any identifying string (request ID, session ID, user ID, etc.):

```python
from acid_transactions import TransactionManager

with TransactionManager(config, context="user-signup-flow-abc123") as txn:
    result = txn.execute("""
        INSERT INTO users (id, name) VALUES (1, 'Alice');
        INSERT INTO audit_log (user_id, action) VALUES (1, 'created');
    """)

print(result.success)         # True/False
print(result.transaction_id)  # Unique 32-char ID
print(result.rows_inserted)   # Total rows across all tables
print(result.tables_affected) # ['users', 'audit_log']
print(result.error)           # Error message if failed
```

### 3. Handle Results

```python
result = txn.execute(sql)

if result.success:
    # All inserts committed atomically
    for detail in result.details:
        print(f"  {detail['table']}: {detail['rows']} rows")
else:
    # Transaction rolled back - no partial data
    print(f"Failed: {result.error}")
```

## How It Works

```
┌─────────────────────────────────────────────────────────────────┐
│                     Transaction Flow                             │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  1. PARSE         SQL Parser extracts INSERT statements          │
│        ↓                                                         │
│  2. VALIDATE      Check tables exist & use MergeTree engines     │
│        ↓                                                         │
│  3. STAGE         CREATE staging tables, execute INSERTs there   │
│        ↓                                                         │
│  4. COMMIT        MOVE PARTITION from staging → target tables    │
│        ↓                                                         │
│  5. CLEANUP       DROP staging tables                            │
│                                                                  │
│  On ANY failure before COMMIT: DROP all staging tables           │
└─────────────────────────────────────────────────────────────────┘
```

## Configuration Options

### ExecutorConfig

For advanced use cases, configure execution behavior:

```python
from acid_transactions import TransactionManager, ExecutorConfig

exec_config = ExecutorConfig(
    parallel_inserts=True,       # Execute INSERTs in parallel (default: False)
    parallel_commits=True,       # MOVE PARTITIONs in parallel (default: False)
    max_workers=4,               # Thread pool size (default: 4)
    pre_commit_delay_seconds=3.0 # Wait for parts visibility (default: 3.0)
)

# Pass to TransactionManager (requires accessing internal _exec_config)
txn = TransactionManager(config, context="my-request")
txn._exec_config = exec_config
```

## Supported SQL

### INSERT ... VALUES

```sql
INSERT INTO orders (id, customer, total) VALUES (1, 'Alice', 99.99);
INSERT INTO orders (id, customer, total) VALUES (2, 'Bob', 149.99);
```

### INSERT ... SELECT

```sql
INSERT INTO orders_backup SELECT * FROM orders WHERE date = today();
```

### Database-Prefixed Tables

```sql
INSERT INTO analytics.events (id, type) VALUES (1, 'click');
INSERT INTO production.orders (id, total) VALUES (1, 100);
```

## Limitations

### SharedMergeTree Only (ClickHouse Cloud)

This framework is designed for **ClickHouse Cloud** using **SharedMergeTree** family engines. It also works with standard **MergeTree** engines for local development and testing.

**ReplicatedMergeTree is not recommended**: While the framework may work with ReplicatedMergeTree, there are no strong guarantees around replication timing and partition moves. For production use, stick to ClickHouse Cloud with SharedMergeTree.

### INSERT Only

UPDATE and DELETE operations are not supported in this version. Using ReplacingMergeTrees is supported, and can be a workaround for updates and deletes.

### No Materialized View Support

Materialized Views attached to target tables **will not be triggered** by MOVE PARTITION commits. If you need MV support, you will have to backfill manually, or avoid using this framework for tables with MVs.

## Testing

```bash
# Run unit tests
pytest tests/ -v

# Run integration tests (requires config.yaml)
cp tests/config-example.yaml tests/config.yaml
# Edit config.yaml with your credentials
pytest tests/test_integration.py -v
```

## Required Permissions

The database user needs the following grants:

```sql
-- Replace 'your_database' and 'your_user' with actual values

-- Table operations (for staging tables)
GRANT CREATE TABLE ON your_database.* TO your_user;
GRANT DROP TABLE ON your_database.* TO your_user;
GRANT ALTER TABLE ON your_database.* TO your_user;

-- Data operations
GRANT INSERT ON your_database.* TO your_user;
GRANT SELECT ON your_database.* TO your_user;

-- Schema validation
GRANT SHOW TABLES ON your_database.* TO your_user;

-- Partition discovery (required for MOVE PARTITION)
GRANT SELECT ON system.parts TO your_user;
```

## Error Handling

The framework returns errors in the result object rather than raising exceptions:

```python
result = txn.execute(sql)

if not result.success:
    if "Parse error" in result.error:
        # Invalid SQL syntax
        pass
    elif "Validation error" in result.error:
        # Table doesn't exist or wrong engine
        pass
    elif "Failed to" in result.error:
        # Execution or commit error
        pass
```

## References

- [Supercharging ClickHouse Data Loads](https://clickhouse.com/blog/supercharge-your-clickhouse-data-loads-part3) - Staging table inspiration
- [SharedMergeTree Architecture](https://clickhouse.com/blog/clickhouse-cloud-boosts-performance-with-sharedmergetree-and-lightweight-updates)
- [MOVE PARTITION Documentation](https://clickhouse.com/docs/sql-reference/statements/alter/partition#move-partition-to-table)
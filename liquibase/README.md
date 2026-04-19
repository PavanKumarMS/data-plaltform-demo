# Liquibase — PostgreSQL Schema Management

This directory manages the schema of the source PostgreSQL database that feeds the data platform. Every schema change is version-controlled, reviewable, and reversible.

## Why Liquibase

The data pipeline depends on a stable contract with its source. If PostgreSQL adds a column, drops a column, or changes a type, the pipeline can break silently. Liquibase gives us:

- **Version control for schema** — every change is a reviewed changelog
- **Rollback** — every changeset has a rollback plan
- **History** — `liquibase history` shows when each change was applied
- **Pipeline alignment** — schema contracts in `schemas/` track the PostgreSQL state

## File structure

```
liquibase/
├── liquibase.properties         # Connection + config (passwords via env)
├── changelog-master.xml         # Entry point, includes all versions
├── changelogs/
│   ├── v001-initial-schema.xml    # Create users, orders, order_items
│   ├── v002-add-address-history.xml  # SCD2 support
│   ├── v003-add-indexes.xml        # DMS CDC performance
│   ├── v004-add-soft-delete.xml    # GDPR compliance
│   └── v005-add-audit-columns.xml  # Schema evolution example
└── README.md
```

## Production workflow

```bash
# Apply all pending changes
liquibase --changeLogFile=changelog-master.xml update

# Preview changes without applying
liquibase --changeLogFile=changelog-master.xml update-sql

# View migration history
liquibase --changeLogFile=changelog-master.xml history

# Rollback last N changes
liquibase --changeLogFile=changelog-master.xml rollback-count 1
```

In CI/CD, every PR that modifies a changelog triggers:
1. `update-sql` to show the diff in the PR comment
2. Test migration on a staging DB
3. After merge, apply to production via a deploy pipeline

## How pipeline stays in sync

Each Liquibase version maps to a schema contract in `../schemas/`:

| Liquibase version | Schema contract version |
|---|---|
| v001 | `schemas/orders_v1.json`, `users_v1.json`, `order_items_v1.json` |
| v004 | `schemas/orders_v2.json` (adds `deleted_at`) |
| v005 | `schemas/orders_v3.json` (adds `created_by`, `updated_by`) |

When Liquibase adds a column, the corresponding JSON schema is bumped to a new version in the same PR. The PySpark reader in `bronze_to_silver.py` loads the schema contract at runtime, so drift is detected immediately.

## Schema change playbook

**Additive change (new nullable column):**
1. Write Liquibase changeset
2. Bump schema contract version
3. Deploy PostgreSQL change
4. Deploy schema contract update
5. Pipeline continues reading with new contract — old data gets null for new column

**Breaking change (drop column, change type):**
1. Write Liquibase changeset (include rollback)
2. Stage deprecation warning in schema contract
3. Update all downstream Silver → Gold transformations
4. Coordinate cutover — drop column only after consumers are ready
5. Keep rollback available for 30 days

**Detecting drift in production:**
- Strict schema enforcement in `bronze_to_silver.py` catches unexpected columns at read time
- Mismatches write to `quarantine/schema_mismatch/` instead of Silver
- Alert fires via CloudWatch → SNS if drift detected

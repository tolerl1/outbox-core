import pytest
from sqlalchemy import insert, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from outbox.schemas import metadata, outbox_message

pytestmark = pytest.mark.integration


async def test_status_check_constraint_rejects_unknown_status(
    engine: AsyncEngine, clean_outbox_table: None
) -> None:
    """Verify that the status column check constraint rejects invalid statuses."""
    async with engine.begin() as conn:
        with pytest.raises(IntegrityError, match="ck_outbox_message_status"):
            await conn.execute(
                insert(outbox_message).values(topic="t", payload=b"{}", status="not-a-real-status")
            )


async def test_row_gets_defaults_when_only_required_fields_are_given(
    engine: AsyncEngine, clean_outbox_table: None
) -> None:
    """Verify that omitted columns receive their configured default values."""
    async with engine.begin() as conn:
        result = await conn.execute(
            insert(outbox_message)
            .values(topic="orders.created", payload=b"{}")
            .returning(outbox_message)
        )
        row = result.one()

    assert row.status == "pending"
    assert row.attempts == 0
    assert row.content_type == "application/json"
    assert row.headers == {}
    assert row.delivered_at is None


async def _describe_schema(conn: AsyncConnection, schema: str) -> dict[str, set[tuple[str, ...]]]:
    """Read the columns, constraints, and indexes Postgres holds for outbox_message."""
    queries = {
        "columns": (
            "SELECT column_name, data_type, is_nullable, coalesce(column_default, ''), "
            "coalesce(identity_generation, '') FROM information_schema.columns "
            "WHERE table_schema = :schema AND table_name = 'outbox_message'"
        ),
        # NOT NULL is covered by is_nullable; Postgres 18 also lists it here.
        "constraints": (
            "SELECT c.conname, pg_get_constraintdef(c.oid) FROM pg_constraint c "
            "JOIN pg_class t ON t.oid = c.conrelid JOIN pg_namespace n ON n.oid = t.relnamespace "
            "WHERE n.nspname = :schema AND t.relname = 'outbox_message' AND c.contype <> 'n'"
        ),
        "indexes": (
            "SELECT indexname, replace(indexdef, schemaname || '.', '') FROM pg_indexes "
            "WHERE schemaname = :schema AND tablename = 'outbox_message'"
        ),
    }
    return {
        kind: {tuple(row) for row in await conn.execute(text(query), {"schema": schema})}
        for kind, query in queries.items()
    }


async def test_the_sqlalchemy_table_matches_the_shipped_migration(engine: AsyncEngine) -> None:
    """Verify schemas.py and 0001_initial.sql build the same table, names included."""
    async with engine.connect() as conn:
        # Rolled back on exit, so the extra schema never outlives the test.
        await conn.execute(text("CREATE SCHEMA from_metadata"))
        await conn.execute(text("SET LOCAL search_path TO from_metadata"))
        await conn.run_sync(lambda sync_conn: metadata.create_all(sync_conn, checkfirst=False))
        from_metadata = await _describe_schema(conn, "from_metadata")
        from_sql = await _describe_schema(conn, "public")

    assert from_sql["columns"]
    assert len(from_sql["indexes"]) == 4
    assert from_metadata == from_sql

from outbox.schemas import outbox_message


def test_primary_key_name_matches_the_one_the_shipped_sql_creates() -> None:
    """Verify the Alembic path and the SQL file agree on the primary key's name.

    The SQL file declares the key inline, so Postgres names it
    `outbox_message_pkey`; the table definition has to produce the same name.
    """
    assert outbox_message.primary_key.name == "outbox_message_pkey"

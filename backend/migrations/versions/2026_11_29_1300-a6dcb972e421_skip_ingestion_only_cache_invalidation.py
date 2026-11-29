"""Keep summary caches valid when only an ingestion timestamp changes."""

from collections.abc import Sequence

from alembic import op

revision: str = "a6dcb972e421"
down_revision: str | None = "d984315aa362"
branch_labels: Sequence[str] | None = None
depends_on: Sequence[str] | None = None


def upgrade() -> None:
    # Energy freshness is read live; the cached aggregates do not use ingested_at.
    op.execute("""
        CREATE OR REPLACE FUNCTION bump_summary_sample_update_revision() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO summary_revision (user_id, day, generation, created_at)
            WITH changed AS (
                SELECT before_rows.data_source_id AS old_source_id, before_rows.recorded_at AS old_recorded_at,
                       after_rows.data_source_id AS new_source_id, after_rows.recorded_at AS new_recorded_at
                FROM old_samples before_rows
                FULL JOIN new_samples after_rows ON before_rows.id = after_rows.id
                WHERE (to_jsonb(before_rows) - 'ingested_at') IS DISTINCT FROM
                      (to_jsonb(after_rows) - 'ingested_at')
            )
            SELECT ds.user_id, (r.recorded_at AT TIME ZONE 'UTC')::date, gen_random_uuid(), now()
            FROM (
                SELECT old_source_id AS data_source_id, old_recorded_at AS recorded_at
                FROM changed WHERE old_source_id IS NOT NULL
                UNION
                SELECT new_source_id, new_recorded_at
                FROM changed WHERE new_source_id IS NOT NULL
            ) r JOIN data_source ds ON ds.id = r.data_source_id
            GROUP BY ds.user_id, (r.recorded_at AT TIME ZONE 'UTC')::date
            ORDER BY ds.user_id, (r.recorded_at AT TIME ZONE 'UTC')::date
            ON CONFLICT (user_id, day) DO UPDATE SET generation = gen_random_uuid();
            RETURN NULL;
        END $$;
    """)


def downgrade() -> None:
    op.execute("""
        CREATE OR REPLACE FUNCTION bump_summary_sample_update_revision() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO summary_revision (user_id, day, generation, created_at)
            SELECT ds.user_id, (r.recorded_at AT TIME ZONE 'UTC')::date, gen_random_uuid(), now()
            FROM (
                SELECT data_source_id, recorded_at FROM old_samples
                UNION SELECT data_source_id, recorded_at FROM new_samples
            ) r JOIN data_source ds ON ds.id = r.data_source_id
            GROUP BY ds.user_id, (r.recorded_at AT TIME ZONE 'UTC')::date
            ORDER BY ds.user_id, (r.recorded_at AT TIME ZONE 'UTC')::date
            ON CONFLICT (user_id, day) DO UPDATE SET generation = gen_random_uuid();
            RETURN NULL;
        END $$;
    """)

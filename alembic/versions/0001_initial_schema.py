"""initial schema: monitor, check_result, incident

Revision ID: 0001
Revises:
Create Date: 2026-07-25

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "monitor",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("url", sa.Text(), nullable=False),
        sa.Column(
            "check_interval_seconds", sa.Integer(), server_default=sa.text("60"), nullable=False
        ),
        sa.Column(
            "expected_status_code", sa.Integer(), server_default=sa.text("200"), nullable=False
        ),
        sa.Column("timeout_seconds", sa.Integer(), server_default=sa.text("10"), nullable=False),
        sa.Column("enabled", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("last_checked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("check_interval_seconds > 0", name="ck_monitor_interval_positive"),
        sa.CheckConstraint("timeout_seconds > 0", name="ck_monitor_timeout_positive"),
        sa.CheckConstraint(
            "expected_status_code BETWEEN 100 AND 599", name="ck_monitor_expected_status_range"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("name"),
    )
    op.create_index("ix_monitor_enabled_last_checked_at", "monitor", ["enabled", "last_checked_at"])

    op.create_table(
        "check_result",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("monitor_id", sa.Integer(), nullable=False),
        sa.Column(
            "checked_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("success", sa.Boolean(), nullable=False),
        sa.Column("status_code", sa.Integer(), nullable=True),
        sa.Column("response_time_ms", sa.Integer(), nullable=True),
        sa.Column("error", sa.Text(), nullable=True),
        sa.Column("tls_days_remaining", sa.Integer(), nullable=True),
        sa.ForeignKeyConstraint(["monitor_id"], ["monitor.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_check_result_monitor_id_checked_at",
        "check_result",
        ["monitor_id", sa.text("checked_at DESC")],
    )

    op.create_table(
        "incident",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("monitor_id", sa.Integer(), nullable=False),
        sa.Column("kind", sa.String(length=32), server_default=sa.text("'http'"), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("cause", sa.Text(), nullable=False),
        sa.CheckConstraint("kind IN ('http', 'tls_expiry')", name="ck_incident_kind_valid"),
        sa.CheckConstraint(
            "resolved_at IS NULL OR resolved_at >= started_at",
            name="ck_incident_resolved_after_started",
        ),
        sa.ForeignKeyConstraint(["monitor_id"], ["monitor.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_incident_monitor_id_started_at",
        "incident",
        ["monitor_id", sa.text("started_at DESC")],
    )
    # Partial unique index: at most one unresolved incident per monitor+kind.
    op.create_index(
        "uq_incident_one_open_per_monitor_kind",
        "incident",
        ["monitor_id", "kind"],
        unique=True,
        postgresql_where=sa.text("resolved_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_incident_one_open_per_monitor_kind", table_name="incident")
    op.drop_index("ix_incident_monitor_id_started_at", table_name="incident")
    op.drop_table("incident")
    op.drop_index("ix_check_result_monitor_id_checked_at", table_name="check_result")
    op.drop_table("check_result")
    op.drop_index("ix_monitor_enabled_last_checked_at", table_name="monitor")
    op.drop_table("monitor")

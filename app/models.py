"""SQLAlchemy 2.x ORM models.

Timestamps are all TIMESTAMP WITH TIME ZONE and always stored in UTC. Incident
kinds are a VARCHAR + CHECK constraint rather than a native PostgreSQL ENUM,
because adding a value to a native enum is an awkward migration and a check
constraint is a one-line ALTER.
"""

from datetime import datetime

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    func,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


# Incident kinds. A monitor may hold one open incident of each kind at the same
# time, so a certificate warning never masks an active outage.
INCIDENT_KIND_HTTP = "http"
INCIDENT_KIND_TLS_EXPIRY = "tls_expiry"
INCIDENT_KINDS = (INCIDENT_KIND_HTTP, INCIDENT_KIND_TLS_EXPIRY)


class Monitor(Base):
    __tablename__ = "monitor"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    url: Mapped[str] = mapped_column(Text, nullable=False)

    check_interval_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("60")
    )
    expected_status_code: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("200")
    )
    timeout_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default=text("10")
    )
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))

    # Written by the worker at the end of each probe. Drives due-selection:
    # a monitor is due when last_checked_at + check_interval_seconds <= now.
    # NULL means "never checked", which is always due.
    last_checked_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    check_results: Mapped[list["CheckResult"]] = relationship(
        back_populates="monitor", cascade="all, delete-orphan", passive_deletes=True
    )
    incidents: Mapped[list["Incident"]] = relationship(
        back_populates="monitor", cascade="all, delete-orphan", passive_deletes=True
    )

    __table_args__ = (
        CheckConstraint("check_interval_seconds > 0", name="ck_monitor_interval_positive"),
        CheckConstraint("timeout_seconds > 0", name="ck_monitor_timeout_positive"),
        CheckConstraint(
            "expected_status_code BETWEEN 100 AND 599",
            name="ck_monitor_expected_status_range",
        ),
        Index("ix_monitor_enabled_last_checked_at", "enabled", "last_checked_at"),
    )


class CheckResult(Base):
    """One row per probe. Append-only; nothing updates a check result."""

    __tablename__ = "check_result"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    monitor_id: Mapped[int] = mapped_column(
        ForeignKey("monitor.id", ondelete="CASCADE"), nullable=False
    )

    # Named checked_at rather than "timestamp": the latter is a reserved word
    # in SQL and needs quoting in every hand-written query.
    checked_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    success: Mapped[bool] = mapped_column(Boolean, nullable=False)

    # NULL when the request never produced a response (DNS failure, timeout,
    # connection refused). The error column carries the reason in that case.
    status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    response_time_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)

    # Days until the leaf certificate expires. NULL for plain http monitors and
    # for https probes where the verifying handshake never completed — which
    # includes an already-expired certificate, since that fails verification
    # and surfaces as a failed check instead.
    tls_days_remaining: Mapped[int | None] = mapped_column(Integer, nullable=True)

    monitor: Mapped["Monitor"] = relationship(back_populates="check_results")

    __table_args__ = (
        # Serves both the stats window queries and the "last N results for this
        # monitor" lookup the incident logic performs.
        Index("ix_check_result_monitor_id_checked_at", "monitor_id", checked_at.desc()),
    )


class Incident(Base):
    """An open-ended period of unhealthiness for one monitor and one kind."""

    __tablename__ = "incident"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    monitor_id: Mapped[int] = mapped_column(
        ForeignKey("monitor.id", ondelete="CASCADE"), nullable=False
    )

    kind: Mapped[str] = mapped_column(
        String(32), nullable=False, server_default=text(f"'{INCIDENT_KIND_HTTP}'")
    )

    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    cause: Mapped[str] = mapped_column(Text, nullable=False)

    monitor: Mapped["Monitor"] = relationship(back_populates="incidents")

    __table_args__ = (
        CheckConstraint(
            "kind IN ('" + "', '".join(INCIDENT_KINDS) + "')",
            name="ck_incident_kind_valid",
        ),
        CheckConstraint(
            "resolved_at IS NULL OR resolved_at >= started_at",
            name="ck_incident_resolved_after_started",
        ),
        # At most one open incident per (monitor, kind). This is the database
        # enforcing the invariant the worker relies on, so a duplicate open can
        # never survive a race between two worker runs.
        Index(
            "uq_incident_one_open_per_monitor_kind",
            "monitor_id",
            "kind",
            unique=True,
            postgresql_where=text("resolved_at IS NULL"),
        ),
        Index("ix_incident_monitor_id_started_at", "monitor_id", started_at.desc()),
    )

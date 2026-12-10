"""
Database schema and helper functions using SQLAlchemy.

Backend is chosen by DATABASE_URL — Postgres when set, the historical SQLite
file at DB_PATH otherwise. See resolve_database_url.
"""

import gzip
import logging
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from dotenv import load_dotenv

# Loaded here, not left to the entry point.
#
# This module resolves DATABASE_URL and builds its engine at import. Every
# entry point that calls load_dotenv() -- app.py, pipeline.py, generate_notes.py
# and the extractors -- does so *after* importing database, so a DATABASE_URL
# living only in .env was invisible: both app.py and pipeline.py silently came
# up on SQLite with the variable sitting right there. Nothing raised; they just
# read and wrote the wrong database.
#
# override=False so a real environment variable always beats the file. On
# GitHub Actions and Render there is no .env at all and the secret wins; this
# only ever fills a gap.
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"),
            override=False)

from sqlalchemy import (
    Column, Integer, String, Text, Float, DateTime, Boolean, Date, JSON,
    LargeBinary, ForeignKey, create_engine, text, UniqueConstraint, Index,
    DDL, event, Numeric
)
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import (DeclarativeBase, Session, deferred, relationship,
                            sessionmaker, undefer)
from sqlalchemy.types import TypeDecorator


class GzippedText(TypeDecorator):
    """Transparent gzip wrapper for large text columns.

    Callers see str both ways; on disk values are gzipped UTF-8 bytes.
    Legacy uncompressed str rows are returned as-is until rewritten,
    which keeps the migration idempotent and lets the model change
    land before the data is rewritten.
    """
    impl = LargeBinary
    cache_ok = True

    GZIP_MAGIC = b"\x1f\x8b"

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, (bytes, bytearray)):
            return bytes(value)
        return gzip.compress(str(value).encode("utf-8"))

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, str):
            return value
        # psycopg2 hands BYTEA back as memoryview rather than bytes. Without
        # it in this check the value falls through unconverted and callers
        # silently receive a memoryview where they expect str.
        if isinstance(value, (bytes, bytearray, memoryview)):
            b = bytes(value)
            if b.startswith(self.GZIP_MAGIC):
                return gzip.decompress(b).decode("utf-8")
            return b.decode("utf-8", errors="replace")
        return value

DB_PATH = os.environ.get(
    "DB_PATH",
    os.path.join(os.path.dirname(__file__), "db", "pension.db"),
)
def normalise_pg_url(url: str) -> str:
    """Pin bare ``postgresql://`` URLs to the psycopg (v3) driver.

    Managed providers (Neon among them) hand out ``postgresql://``, which
    SQLAlchemy 2.0 maps to psycopg2 — a driver this project does not install.
    Worse than the ImportError: if psycopg2 happens to be present it returns
    BYTEA as ``memoryview``, a shape GzippedText only learned to handle
    defensively. Normalising here keeps every tool on ``psycopg[binary]``.
    """
    if url.startswith("postgresql://"):
        return "postgresql+psycopg://" + url[len("postgresql://"):]
    if url.startswith("postgres://"):        # heroku-style legacy alias
        return "postgresql+psycopg://" + url[len("postgres://"):]
    return url


def resolve_database_url(env=None, db_path: str | None = None) -> str:
    """The URL to connect to, taken from the environment.

    ``DATABASE_URL`` wins when it holds a non-empty value; otherwise the
    historical SQLite file. Both Render and GitHub Actions materialise an
    unset secret as the empty string, which is why a blank value falls
    through to SQLite rather than being handed to create_engine as a DSN —
    the failure mode there is an unparseable-URL traceback at import, i.e. a
    dead deploy rather than a running app on the old backend.

    Pure, and takes its environment as an argument, because this module
    builds its engine at import: the only other way to exercise it would be
    to reload the module, and a reload orphans the ORM classes and breaks
    SQLAlchemy's mapper registry (see tests/conftest.py).
    """
    env = os.environ if env is None else env
    url = (env.get("DATABASE_URL") or "").strip()
    if url:
        return normalise_pg_url(url)
    return f"sqlite:///{db_path or DB_PATH}"


def create_app_engine(url: str):
    """An engine tuned for the backend the URL names.

    Neon drops idle connections, so a Postgres engine needs pre-ping:
    without it the first query after an idle period raises OperationalError
    rather than reconnecting, which under Streamlit surfaces as a stack
    trace on a page the user simply left open. SQLite keeps today's
    settings untouched — its pool has no pre-ping to set and pool_recycle
    is meaningless for a local file.
    """
    if url.startswith("postgresql"):
        # No connect_args options here, deliberately. Raising
        # idle_in_transaction_session_timeout would be the obvious answer to
        # the pipeline's IdleInTransactionSessionTimeout, and it cannot be
        # done: Neon's pooled endpoint rejects `options` startup parameters
        # outright, so the attempt breaks every connection rather than
        # loosening one setting.
        #
        # It is also the wrong answer. The pooler is pgbouncer in transaction
        # mode, where a server connection is held for the life of a
        # transaction — so a transaction left open across minutes of network
        # I/O pins a backend whether or not it is allowed to. Short sessions
        # are the requirement, not a courtesy; see pipeline.py's log_session.
        return create_engine(url, echo=False, pool_pre_ping=True,
                             pool_recycle=300)
    return create_engine(url, echo=False)


DATABASE_URL = resolve_database_url()
engine = create_app_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)


class Base(DeclarativeBase):
    pass


def utcnow() -> datetime:
    """Current UTC time, timezone-aware.

    The single source of truth for "now" across the codebase. Never use
    utcnow(): it is naive (so it cannot survive a Postgres
    TIMESTAMPTZ round-trip) and deprecated since Python 3.12.
    """
    return datetime.now(timezone.utc)


# Retained so the 17 existing column defaults keep working unchanged.
_utcnow = utcnow


def as_utc(value: Optional[datetime]) -> Optional[datetime]:
    """Normalise a datetime read from the database to aware UTC.

    Reads come back aware on Postgres (TIMESTAMPTZ) but naive on SQLite, which
    ignores the timezone flag entirely. Every stored value is UTC on both (see
    the 2026-08-19 audit: no writer has ever used local time), so a missing
    tzinfo can simply be attached rather than computed.

    Needed wherever a stored value meets utcnow() *in Python* — comparison or
    arithmetic — because mixing naive and aware raises TypeError. Values bound
    into SQL do not need it: SQLAlchemy strips the offset when binding to
    SQLite.

    This is not a transitional shim. Step 4 of the migration dual-runs
    Postgres beside SQLite, so both shapes are live at the same time.
    """
    if value is None:
        return None
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


# An aware floor, for sorting rows whose datetime is NULL.
MIN_UTC = datetime.min.replace(tzinfo=timezone.utc)


def sort_key(value: Optional[datetime]) -> datetime:
    """A datetime safe to sort a mixed column by, on either backend.

    The idiom this replaces — falling back to a bare ``datetime.min`` when the
    column is NULL — is a silent Postgres bug. That sentinel is naive, so the
    moment one row in the list has a NULL date and another does not, sorted()
    compares it against an aware value and raises:

        TypeError: can't compare offset-naive and offset-aware datetimes

    On SQLite reads are naive too, so it never fires. It took running the
    Streamlit app itself against Neon to surface it — the read layer returned
    correct data and the crash was in the sort above it.
    """
    return as_utc(value) or MIN_UTC


# ---------------------------------------------------------------------------
# Models
# ---------------------------------------------------------------------------

class Plan(Base):
    __tablename__ = "plans"

    id = Column(String, primary_key=True)           # e.g. "calpers"
    name = Column(String, nullable=False)
    abbreviation = Column(String)
    state = Column(String(2))
    aum_billions = Column(Float)
    website = Column(String)
    materials_url = Column(String)
    fiscal_year_end = Column(String(5))             # MM-DD, e.g. "06-30"

    meetings = relationship("Meeting", back_populates="plan", cascade="all, delete-orphan")
    documents = relationship("Document", back_populates="plan", cascade="all, delete-orphan")


class Meeting(Base):
    __tablename__ = "meetings"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    meeting_date = Column(DateTime(timezone=True))
    meeting_type = Column(String)       # board, investment, audit, etc.
    title = Column(String)
    source_url = Column(String)

    plan = relationship("Plan", back_populates="meetings")
    documents = relationship("Document", back_populates="meeting", cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("plan_id", "meeting_date", "meeting_type", name="uq_meeting"),
    )


# Document types that are not board-meeting material, kept out of the meeting
# feed and the Activity tab. "actuarial_valuation" holds a valuation report
# filed for a plan with no standalone CAFR (ct_trs), so it is neither a CAFR
# nor meeting material.
NON_MEETING_DOC_TYPES = ("cafr", "performance", "actuarial_valuation")


class Document(Base):
    __tablename__ = "documents"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    meeting_id = Column(Integer, ForeignKey("meetings.id"), nullable=True)
    url = Column(String, nullable=False, unique=True)
    filename = Column(String)
    doc_type = Column(String)           # agenda, board_pack, minutes, performance, cafr, actuarial_valuation
    local_path = Column(String)         # path to downloaded file
    file_size_bytes = Column(Integer)
    downloaded_at = Column(DateTime(timezone=True))
    # Deferred: this column is half the database (33.7 MB gzipped over 4,257
    # rows) and most callers never read it. Loading it eagerly is what
    # exhausted Neon's transfer quota four days after the Postgres cutover --
    # queries.cafr_coverage_rows() alone moved 5.2 MB per call to count
    # fiscal years. Access still works transparently; bulk readers that walk
    # many documents should say .options(undefer(Document.extracted_text)).
    extracted_text = deferred(Column(GzippedText))
    extraction_status = Column(String, default="pending")   # pending, done, failed
    page_count = Column(Integer)
    meeting_date = Column(DateTime(timezone=True))     # parsed from document or filename
    fiscal_year = Column(Integer)       # CAFR/ACFR fiscal year (e.g. 2024); null for non-CAFR docs

    # PDF retention (docs/superpowers/specs/2026-08-29-pdf-retention-design.md).
    # content_sha256 is the R2 object key; null means "not stored" -- either
    # not yet backfilled, or unrecoverable because the source URL is dead.
    # local_path stays meaningful: it is no longer the only copy, but a
    # machine that happens to have the file should still use it.
    content_sha256 = Column(String(64))
    r2_uploaded_at = Column(DateTime(timezone=True))
    # retention_status records *why* content_sha256 is still null, so the
    # corpus distinguishes "not yet stored" from "gone forever" (spec §5):
    #   None            never attempted, or stored successfully (success is
    #                   signalled by content_sha256, not by this column)
    #   "unrecoverable" re-fetch hit a definitive permanent failure (a 4xx
    #                   other than 408/429, or a 200 that isn't a PDF).
    #                   The backfill skips these on resume.
    #   "transient"     re-fetch failed for a reason that may resolve later
    #                   (timeout, connection reset, 5xx, 408, 429, anything
    #                   unclassified). The backfill retries these.
    # A row can carry both a marker and a hash: a document marked dead by URL
    # is still stored if its bytes later turn up on disk. So the permanent
    # floor is  retention_status = 'unrecoverable' AND content_sha256 IS NULL,
    # never the marker alone.
    retention_status = Column(String(32))

    plan = relationship("Plan", back_populates="documents")
    meeting = relationship("Meeting", back_populates="documents")
    summary = relationship("Summary", back_populates="document", uselist=False,
                           cascade="all, delete-orphan")

    __table_args__ = (
        Index("ix_documents_plan_id", "plan_id"),
        Index("ix_documents_meeting_date", "meeting_date"),
        Index("ix_documents_plan_fy", "plan_id", "doc_type", "fiscal_year"),
    )


class CafrRefreshLog(Base):
    """Per-plan outcome from each monthly CAFR refresh run."""
    __tablename__ = "cafr_refresh_log"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    run_at = Column(DateTime(timezone=True), nullable=False)
    expected_year = Column(Integer)            # the FY we were checking for
    status = Column(String, nullable=False)
    # status values: "saved" | "already_have" | "not_yet_published" | "url_failed"
    #              | "validation_failed" | "no_strategy" | "error"
    url_tried = Column(String)
    document_id = Column(Integer, ForeignKey("documents.id"))  # set when saved
    notes = Column(Text)

    __table_args__ = (
        Index("ix_refresh_plan_run", "plan_id", "run_at"),
    )


class CafrExtract(Base):
    """One row per CAFR document we've extracted Investment Section data from."""
    __tablename__ = "cafr_extract"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    # Nullable: a CAFR extraction outlives its PDF. The prune scripts delete
    # documents whose generic text extraction failed even when this table holds
    # a good extraction read straight from the PDF, and the PDFs are never
    # committed. Clearing the provenance beats discarding the data — see
    # scripts/repair_orphaned_document_refs.py.
    document_id = Column(Integer, ForeignKey("documents.id"), unique=True)
    fiscal_year = Column(Integer)
    investment_policy_text = Column(Text)
    extracted_at = Column(DateTime(timezone=True))
    model_used = Column(String)
    pages_used = Column(String)        # e.g. "45-78" — which PDF pages fed the extraction
    text_hash = Column(String)         # MD5 of the section text — skip re-extraction
    notes = Column(Text)

    plan = relationship("Plan")
    document = relationship("Document")
    allocations = relationship("CafrAllocation", back_populates="extract",
                               cascade="all, delete-orphan")
    performance = relationship("CafrPerformance", back_populates="extract",
                               cascade="all, delete-orphan")

    __table_args__ = (
        Index("ix_cafr_extract_plan_fy", "plan_id", "fiscal_year"),
    )


class CafrAllocation(Base):
    """Long-form asset-allocation row: one per (CAFR, asset class)."""
    __tablename__ = "cafr_allocation"

    id = Column(Integer, primary_key=True, autoincrement=True)
    cafr_extract_id = Column(Integer, ForeignKey("cafr_extract.id"), nullable=False)
    asset_class = Column(String, nullable=False)
    target_pct = Column(Float)
    actual_pct = Column(Float)
    target_range_low = Column(Float)
    target_range_high = Column(Float)
    notes = Column(String)

    extract = relationship("CafrExtract", back_populates="allocations")

    __table_args__ = (
        Index("ix_cafr_alloc_extract", "cafr_extract_id"),
    )


class CafrPerformance(Base):
    """Long-form performance row: one per (CAFR, scope, period)."""
    __tablename__ = "cafr_performance"

    id = Column(Integer, primary_key=True, autoincrement=True)
    cafr_extract_id = Column(Integer, ForeignKey("cafr_extract.id"), nullable=False)
    scope = Column(String, nullable=False)         # "total_fund" or asset class name
    period = Column(String, nullable=False)        # "fy" | "1y" | "3y" | "5y" | "10y" | "since_inception"
    return_pct = Column(Float)
    benchmark_return_pct = Column(Float)
    benchmark_name = Column(String)
    notes = Column(String)

    extract = relationship("CafrExtract", back_populates="performance")

    __table_args__ = (
        Index("ix_cafr_perf_extract", "cafr_extract_id"),
        Index("ix_cafr_perf_lookup", "cafr_extract_id", "scope", "period"),
    )


class PerformanceReportExtract(Base):
    """One row per ``doc_type='performance'`` document we've structured.

    Unlike ``CafrExtract``, this is not fiscal-year keyed: these are periodic
    (monthly/quarterly) investment-performance reports, so the natural key is
    the report's own as-of date. ``fund_scope`` carries the sub-fund name for
    plans (e.g. NYC Retirement Systems) whose comptroller publishes one PDF
    per constituent system rather than one plan-wide report — most plans
    leave it null.
    """
    __tablename__ = "performance_report_extract"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    document_id = Column(Integer, ForeignKey("documents.id"), unique=True, nullable=False)
    fund_scope = Column(String)          # e.g. "NYCERS", "TRS", "POLICE" — null if not multi-fund
    as_of_date = Column(String(10))      # YYYY-MM-DD, the report's own reporting date
    extracted_at = Column(DateTime(timezone=True))
    model_used = Column(String)
    text_hash = Column(String)
    notes = Column(Text)

    plan = relationship("Plan")
    document = relationship("Document")
    returns = relationship("PerformanceReportReturn", back_populates="extract",
                           cascade="all, delete-orphan")

    __table_args__ = (
        Index("ix_perf_report_extract_plan", "plan_id"),
    )


class PerformanceReportReturn(Base):
    """Long-form periodic return row: one per (extract, scope, period)."""
    __tablename__ = "performance_report_return"

    id = Column(Integer, primary_key=True, autoincrement=True)
    extract_id = Column(Integer, ForeignKey("performance_report_extract.id"), nullable=False)
    scope = Column(String, nullable=False)   # "total_fund" or asset class name
    period = Column(String, nullable=False)  # "1mo" | "3mo" | "fytd" | "fy_prior" | ...
    return_pct = Column(Float)
    benchmark_return_pct = Column(Float)
    benchmark_name = Column(String)
    notes = Column(String)

    extract = relationship("PerformanceReportExtract", back_populates="returns")

    __table_args__ = (
        Index("ix_perf_report_return_extract", "extract_id"),
        Index("ix_perf_report_return_lookup", "extract_id", "scope", "period"),
    )


class IpsExtract(Base):
    """Extracted allocation and governance data from an Investment Policy Statement (IPS).

    One row per IPS document we've structured; unique on ips_document_id
    (replaced in place when text_hash or prompt_version changes)
    per prompt_version so a prompt bump triggers re-extraction.
    """
    __tablename__ = "ips_extracts"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    ips_document_id = Column(Integer, ForeignKey("ips_documents.id"), nullable=False, unique=True)
    extracted_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    model_used = Column(String)
    prompt_version = Column(String)
    text_hash = Column(String)                       # md5 of the IPS text
    target_return_pct = Column(Float)
    effective_date = Column(String(10))              # YYYY-MM-DD
    adopted_date = Column(String(10))                # YYYY-MM-DD
    objectives = Column(Text)                        # JSON
    rebalancing_policy = Column(Text)                # JSON
    permitted_prohibited = Column(Text)              # JSON
    governance = Column(Text)                        # JSON
    manager_structure = Column(Text)                 # JSON
    esg_divestment_text = Column(Text)               # plain text
    notes = Column(Text)

    plan = relationship("Plan")
    ips_document = relationship("IpsDocument")
    allocations = relationship("IpsAllocation", back_populates="extract",
                               cascade="all, delete-orphan")

    __table_args__ = (
        Index("ix_ips_extract_plan", "plan_id"),
    )


class IpsAllocation(Base):
    """Long-form asset-allocation row: one per (IPS extract, asset class)."""
    __tablename__ = "ips_allocations"

    id = Column(Integer, primary_key=True, autoincrement=True)
    ips_extract_id = Column(Integer, ForeignKey("ips_extracts.id"), nullable=False)
    asset_class = Column(String, nullable=False)     # raw, as stated in IPS
    target_pct = Column(Float)
    range_low = Column(Float)
    range_high = Column(Float)

    extract = relationship("IpsExtract", back_populates="allocations")

    __table_args__ = (
        Index("ix_ips_allocation_extract", "ips_extract_id"),
    )


class CafrActuarial(Base):
    """Extracted actuarial data from a CAFR document.

    One row per CAFR document we've extracted actuarial metrics from;
    idempotent on (plan_id, document_id) so each document yields at most
    one row across all prompt versions.
    """
    __tablename__ = "cafr_actuarial"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    document_id = Column(Integer, ForeignKey("documents.id"), nullable=False, unique=True)
    fiscal_year = Column(Integer)
    valuation_date = Column(String(10))              # YYYY-MM-DD
    funded_ratio_pct = Column(Float)
    market_funded_ratio_pct = Column(Float)
    actuarial_value_assets_millions = Column(Float)
    actuarial_accrued_liability_millions = Column(Float)
    unfunded_aal_millions = Column(Float)
    net_pension_liability_millions = Column(Float)
    discount_rate_pct = Column(Float)
    assumed_return_pct = Column(Float)
    inflation_pct = Column(Float)
    payroll_growth_pct = Column(Float)
    amortization_years = Column(Float)
    employer_contribution_rate_pct = Column(Float)
    employee_contribution_rate_pct = Column(Float)
    adc_millions = Column(Float)                     # Actuarially Determined Contribution
    adc_pct_contributed = Column(Float)
    members_active = Column(Integer)
    members_retired = Column(Integer)
    actuary_firm = Column(String)
    extracted_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    model_used = Column(String)
    prompt_version = Column(String)
    text_hash = Column(String)                       # md5 of the source text
    pages_used = Column(String)                      # e.g. "10-23"
    notes = Column(Text)

    plan = relationship("Plan")
    document = relationship("Document")

    __table_args__ = (
        Index("ix_cafr_actuarial_plan", "plan_id"),
        Index("ix_cafr_actuarial_plan_fy", "plan_id", "fiscal_year"),
    )


class PlanManagerRoster(Base):
    """Asset manager, consultant, custodian, or actuary associated with a plan.

    One row per (plan, canonical_name, role) — captures the roster of
    external service providers and their asset-class assignments over time.
    """
    __tablename__ = "plan_manager_roster"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    canonical_name = Column(String, nullable=False)
    role = Column(String, nullable=False)             # manager|consultant|custodian|actuary
    asset_class_raw = Column(String)                 # raw text from source
    asset_class_canonical = Column(String)           # mapped to ASSET_CLASS_CANONICAL
    status = Column(String, nullable=False)          # current|terminated|unknown
    first_seen = Column(String(10))                  # YYYY-MM-DD
    last_seen = Column(String(10))                   # YYYY-MM-DD
    evidence = Column(Text)                          # JSON: array of {source, date, context}
    confidence = Column(Float)
    derived_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    plan = relationship("Plan")

    __table_args__ = (
        UniqueConstraint("plan_id", "canonical_name", "role", name="uq_roster_plan_name_role"),
        Index("ix_roster_plan", "plan_id"),
    )


class FundActionExtract(Base):
    """Cache of Haiku's per-fund split of one investment action.

    Keyed by a hash of the action's JSON, so the same action appearing in an
    agenda, a board pack and a dedup summary is paid for once. Never reads
    ``documents.extracted_text``. See funds/extract.py.
    """
    __tablename__ = "fund_action_extracts"

    action_hash = Column(String(40), primary_key=True)
    items_json = Column(Text, nullable=False)        # JSON list of per-fund items
    model = Column(String)
    created_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)


class PlanNoteFactRead(Base):
    """Cache of one document's year-note facts (IPS, staffing, other).

    Keyed by document and by a hash of the model and prompt, so a document is
    paid for once per prompt version. Editing the prompt in yearnotes/facts.py
    makes every document pending again. A document too short to be worth
    reading gets a row with an empty list, so it is not examined twice.
    """
    __tablename__ = "plan_note_fact_reads"

    id = Column(Integer, primary_key=True, autoincrement=True)
    document_id = Column(Integer, ForeignKey("documents.id"), nullable=False, index=True)
    prompt_hash = Column(String(40), nullable=False)
    items_json = Column(Text, nullable=False)        # JSON list of {category, text, quote}
    dropped_quotes = Column(Integer, default=0)      # items whose quote was not in the text
    model = Column(String(64))
    cost_usd = Column(Numeric(10, 6))
    created_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint("document_id", "prompt_hash", name="uq_plan_note_fact_read"),
    )


class Fund(Base):
    """One canonical fund (manager + series + number). Rebuilt wholesale by
    funds/build.py, so ids are not stable across rebuilds — refer to funds
    by ``fund_key`` or ``canonical_name``."""
    __tablename__ = "funds"

    id = Column(Integer, primary_key=True, autoincrement=True)
    fund_key = Column(String, nullable=False, unique=True)
    canonical_name = Column(String)
    manager_canonical = Column(String)
    series = Column(String)
    number = Column(Integer)                         # fund number or vintage year
    asset_class = Column(String)


class FundCommitment(Base):
    """A plan's commitment to a fund, deduplicated across documents.

    ``fund_id`` is null for a manager-only row: a commitment to a manager
    where no specific fund was named. Those are never merged into a fund.
    """
    __tablename__ = "fund_commitments"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    fund_id = Column(Integer, ForeignKey("funds.id"))
    manager_canonical = Column(String)
    fund_name_raw = Column(String)
    vehicle = Column(String)
    asset_class = Column(String)
    amount_millions = Column(Float)
    status = Column(String, nullable=False)          # approved|proposed|pipeline|declined|unknown
    first_seen = Column(String(10))                  # YYYY-MM-DD
    last_seen = Column(String(10))
    evidence = Column(Text)                          # JSON: [{document_id, meeting_date, doc_type, url, quote}]
    match_confidence = Column(String)                # exact|alias|unnumbered|manager_only
    derived_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint("plan_id", "fund_id", name="uq_fund_commitment_plan_fund"),
        Index("ix_fund_commitments_plan", "plan_id"),
        Index("ix_fund_commitments_fund", "fund_id"),
        Index("ix_fund_commitments_manager", "manager_canonical"),
    )


class Publication(Base):
    """One row per scheduled Insights publication, regardless of status.

    Lifecycle: generating → awaiting_approval → (approved | rejected | expired)
                                              ↓ approved
                                          published

    `(cadence, period_start)` is unique — re-running a cycle for the same
    period reuses the existing row rather than creating a duplicate.
    """
    __tablename__ = "publications"

    id = Column(Integer, primary_key=True, autoincrement=True)
    cadence = Column(String, nullable=False)        # 'weekly' | 'monthly' | 'annual'
    period_start = Column(Date, nullable=False)
    period_end = Column(Date, nullable=False)
    status = Column(String, nullable=False, default="generating")
    # status values: generating, awaiting_approval, approved, rejected,
    #                published, expired, failed

    draft_markdown = Column(Text)               # populated after compose
    pdf_path = Column(String)                   # populated after render
    composed_at = Column(DateTime(timezone=True))
    approved_at = Column(DateTime(timezone=True))
    rejected_at = Column(DateTime(timezone=True))
    published_at = Column(DateTime(timezone=True))
    expires_at = Column(DateTime(timezone=True))               # 7 days after composed_at
    error_message = Column(Text)                # if status='failed'
    reminder_sent_at = Column(DateTime(timezone=True))         # 72-hour nudge
    subscribers_notified_at = Column(DateTime(timezone=True))  # set once subscriber fan-out has run

    # For monthly/annual: the publication ids of the lower-cadence inputs
    source_publication_ids = Column(JSON)       # list[int] or null

    tokens = relationship("ApprovalToken", back_populates="publication",
                          cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("cadence", "period_start", name="uq_publication_cadence_period"),
        Index("ix_publication_status", "status"),
    )


class ApprovalToken(Base):
    """Magic-link tokens for one-click approval/rejection.

    Two tokens are issued per publication — one for approve, one for reject.
    Tokens expire after `APPROVAL_TOKEN_TTL_DAYS` (default 7) and are
    single-use (consumed_at is set atomically with the action).
    """
    __tablename__ = "approval_tokens"

    id = Column(Integer, primary_key=True, autoincrement=True)
    publication_id = Column(Integer, ForeignKey("publications.id"), nullable=False)
    token_hash = Column(String, nullable=False, unique=True)  # sha256 of raw token
    action = Column(String, nullable=False)     # 'approve' | 'reject'
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    expires_at = Column(DateTime(timezone=True), nullable=False)
    consumed_at = Column(DateTime(timezone=True))

    publication = relationship("Publication", back_populates="tokens")

    __table_args__ = (
        Index("ix_approval_token_pub", "publication_id"),
    )


class DailyRun(Base):
    """One row per successfully-sent daily digest.

    The lookback window for "what's new" is anchored on
    ``MAX(sent_at)``. Recording the row advances the window even on
    approval-gated days, so an unapproved day doesn't block subsequent
    digests.
    """
    __tablename__ = "daily_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    sent_at = Column(DateTime(timezone=True), nullable=False)
    publication_id = Column(Integer, ForeignKey("publications.id"), nullable=False)
    docs_count = Column(Integer, nullable=False)
    triggers = Column(JSON, nullable=False, default=list)
    # triggers values: ["volume:14"], ["keyword:RFP", "reappear:txteachers"], etc.
    approval_gated = Column(Boolean, nullable=False, default=False)

    __table_args__ = (
        Index("ix_daily_runs_sent_at", "sent_at"),
    )


class Subscriber(Base):
    """A public subscriber to one or more insights cadences.

    Sign-up flow is double opt-in: the row lands in ``status="pending"``
    until the user clicks the confirmation magic link, at which point it
    flips to ``"confirmed"``. The admin can flip a confirmed row to
    ``"disabled"`` to suppress sends without losing the history. The
    user themselves can flip to ``"unsubscribed"`` via the unsubscribe
    link in any digest email.
    """
    __tablename__ = "subscribers"

    id = Column(Integer, primary_key=True, autoincrement=True)
    email = Column(String, nullable=False, unique=True)
    weekly = Column(Boolean, default=False, nullable=False)
    monthly = Column(Boolean, default=False, nullable=False)
    quarterly = Column(Boolean, default=False, nullable=False)
    status = Column(String, nullable=False, default="pending")
    # status values: pending, confirmed, disabled, unsubscribed
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    confirmed_at = Column(DateTime(timezone=True))
    unsubscribed_at = Column(DateTime(timezone=True))
    last_email_sent_at = Column(DateTime(timezone=True))
    signup_ip = Column(String)

    tokens = relationship("SubscriberToken", back_populates="subscriber",
                          cascade="all, delete-orphan")

    __table_args__ = (
        Index("ix_subscribers_status", "status"),
    )


class SubscriberToken(Base):
    """Magic-link tokens for the subscriber lifecycle.

    Mirrors ``ApprovalToken`` but keyed on a subscriber, with a wider
    action vocabulary: ``confirm`` (double opt-in), ``unsubscribe``
    (one-click off in every digest footer), and ``update_preferences``
    (rare; emailed on request to flip cadence checkboxes).

    Like approval tokens these are single-use and SHA-256-hashed at rest.
    """
    __tablename__ = "subscriber_tokens"

    id = Column(Integer, primary_key=True, autoincrement=True)
    subscriber_id = Column(Integer, ForeignKey("subscribers.id"), nullable=False)
    token_hash = Column(String, nullable=False, unique=True)
    action = Column(String, nullable=False)     # 'confirm' | 'unsubscribe' | 'update_preferences'
    created_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    expires_at = Column(DateTime(timezone=True), nullable=False)
    consumed_at = Column(DateTime(timezone=True))

    subscriber = relationship("Subscriber", back_populates="tokens")

    __table_args__ = (
        Index("ix_subscriber_token_sub", "subscriber_id"),
    )


class WeeklyRun(Base):
    """One row per weekly scrape/extract run, for resumability and audit."""
    __tablename__ = "weekly_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    period_start = Column(Date, nullable=False)
    period_end = Column(Date, nullable=False)
    started_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    completed_at = Column(DateTime(timezone=True))
    status = Column(String, nullable=False, default="running")
    # status: running, succeeded, failed, partial

    plans_total = Column(Integer)
    plans_completed = Column(Integer, default=0)
    documents_fetched = Column(Integer, default=0)
    records_extracted = Column(Integer, default=0)
    error_message = Column(Text)

    plan_runs = relationship("WeeklyRunPlan", back_populates="run",
                             cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("period_start", name="uq_weekly_run_period"),
        Index("ix_weekly_run_status", "status"),
    )


class WeeklyRunPlan(Base):
    """One row per (run, plan) — supports per-plan resumability."""
    __tablename__ = "weekly_run_plans"

    id = Column(Integer, primary_key=True, autoincrement=True)
    run_id = Column(Integer, ForeignKey("weekly_runs.id"), nullable=False)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    status = Column(String, nullable=False, default="pending")
    # status: pending, fetching, extracting, succeeded, failed, skipped
    error_message = Column(Text)
    started_at = Column(DateTime(timezone=True))
    completed_at = Column(DateTime(timezone=True))
    documents_fetched = Column(Integer, default=0)

    run = relationship("WeeklyRun", back_populates="plan_runs")

    __table_args__ = (
        UniqueConstraint("run_id", "plan_id", name="uq_weekly_run_plan"),
        Index("ix_weekly_run_plan_status", "run_id", "status"),
    )


class Summary(Base):
    __tablename__ = "summaries"

    id = Column(Integer, primary_key=True, autoincrement=True)
    document_id = Column(Integer, ForeignKey("documents.id"), nullable=False, unique=True)
    summary_text = Column(Text)
    key_topics = Column(Text)           # JSON list of topic strings
    investment_actions = Column(Text)   # JSON list: manager hires/fires, allocation changes
    decisions = Column(Text)            # JSON list of formal decisions/votes
    performance_data = Column(Text)     # JSON: returns by asset class if present
    generated_at = Column(DateTime(timezone=True))
    model_used = Column(String)
    text_hash = Column(String)          # MD5 of extracted_text — skip re-summarizing duplicates

    document = relationship("Document", back_populates="summary")


# Postgres full-text index over the same four columns SQLite indexes with
# FTS5. A GIN index on a computed tsvector: the text is already stored, so
# this adds only the index, not a second copy of the content.
#
# Declared as a DDL event rather than an Index() object for two reasons: an
# Index() built from a bare text() expression has no table association and is
# silently never created, and this statement is not valid on SQLite, which
# still has to run create_all() for every test in the suite.
_PG_SEARCH_INDEX_SQL = (
    "CREATE INDEX IF NOT EXISTS ix_summaries_search_vector "
    "ON summaries USING gin (to_tsvector('english', "
    "coalesce(summary_text,'') || ' ' || coalesce(key_topics,'') || ' ' || "
    "coalesce(investment_actions,'') || ' ' || coalesce(decisions,'')))"
)

event.listen(
    Summary.__table__,
    "after_create",
    DDL(_PG_SEARCH_INDEX_SQL).execute_if(dialect="postgresql"),
)


def _init_pg_search_index(engine_) -> bool:
    """Ensure the GIN search index exists on an already-created Postgres.

    ``after_create`` only fires when create_all() actually creates
    ``summaries``. Against a Postgres where the table already exists — the
    normal case after the first deploy — the event never runs, so the index
    would never appear. The statement is IF NOT EXISTS, so calling it from
    init_db() every time is idempotent. Not attempted on SQLite, which has
    neither GIN nor tsvector.
    """
    if engine_.dialect.name != "postgresql":
        return False
    with engine_.begin() as conn:
        conn.exec_driver_sql(_PG_SEARCH_INDEX_SQL)
    return True


# ---------------------------------------------------------------------------
# RFP pipeline tables (added without Alembic; init_db() creates if missing)
# ---------------------------------------------------------------------------

# Confidence threshold below which a record is held back from the default
# API view and surfaces only via ?include_review=true.
RFP_REVIEW_CONFIDENCE_THRESHOLD = 0.70

# Bumped when the prompt, schema, or extraction logic changes in a way that
# invalidates prior extractions. Old records remain in the table for
# regression analysis; the orchestrator re-extracts when prompt_version
# changes.
RFP_PROMPT_VERSION = "rfp_v1"


def _new_run_id() -> str:
    return uuid.uuid4().hex


class DocumentHealth(Base):
    """
    Stage-1 PDF-quality diagnostic verdict for one document. One row per
    (document, prompt_version) so a prompt bump triggers re-diagnosis +
    re-extraction; the row also doubles as the "this doc has been processed"
    marker used by get_documents_pending_rfp_extraction.
    """

    __tablename__ = "document_health"

    document_id = Column(Integer, ForeignKey("documents.id"), primary_key=True)
    prompt_version = Column(String, primary_key=True, default=RFP_PROMPT_VERSION)
    stage1_verdict = Column(String, nullable=False)   # STAGE_1_HEALTHY | STAGE_1_SUSPECTED | NO_TASK_CONTENT
    blank_pages = Column(Integer, default=0)
    scanned_pages = Column(Integer, default=0)
    garbled_pages = Column(Integer, default=0)
    task_relevant_pages = Column(Integer, default=0)
    structure_score = Column(Float)
    rationale = Column(Text)                          # JSON list of strings
    evaluated_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)


class RFPRecord(Base):
    """One structured RFP extracted from a document, validated against rfp_schema.json."""

    __tablename__ = "rfp_records"

    rfp_id = Column(String(16), primary_key=True)
    document_id = Column(Integer, ForeignKey("documents.id"), nullable=False)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    record = Column(Text, nullable=False)             # JSON-serialized full record
    extraction_confidence = Column(Float, nullable=False)
    needs_review = Column(Boolean, nullable=False, default=False)
    prompt_version = Column(String, nullable=False, default=RFP_PROMPT_VERSION)
    extracted_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    __table_args__ = (
        Index("ix_rfp_plan", "plan_id"),
        Index("ix_rfp_extracted_at", "extracted_at"),
        Index("ix_rfp_needs_review", "needs_review"),
    )


class PipelineRun(Base):
    """One row per RFP-extraction run, for observability and the API health block."""

    __tablename__ = "pipeline_runs"

    run_id = Column(String(32), primary_key=True, default=_new_run_id)
    started_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    completed_at = Column(DateTime(timezone=True))
    documents_discovered = Column(Integer, default=0)
    documents_processed = Column(Integer, default=0)
    records_extracted = Column(Integer, default=0)
    errors = Column(Text, default="[]")               # JSON list of error strings
    status = Column(String, nullable=False, default="running")  # running|succeeded|failed


class TwinSnapshot(Base):
    """One materialized digital-twin state per plan per content change.

    ``facets`` is the full twin JSON (see docs/superpowers/specs/
    2026-07-10-digital-twin-design.md) stored via GzippedText. A row is
    written only when ``facets_hash`` (sha256 of the canonical facets
    JSON) differs from the plan's latest snapshot, so the table stays
    small while still answering "what did we know on date X".
    ``changed_facets`` (JSON list of facet names that differ from the
    previous snapshot) is the future change-alert feed.
    """

    __tablename__ = "twin_snapshots"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    built_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    schema_version = Column(String, nullable=False)
    facets = Column(GzippedText)                      # full twin JSON (str)
    facets_hash = Column(String(64), nullable=False)
    changed_facets = Column(Text, default="[]")       # JSON list[str]
    completeness = Column(Text, default="{}")         # JSON dict facet->0..1
    freshness = Column(Text, default="{}")            # JSON dict facet->date|null

    __table_args__ = (
        Index("ix_twin_snapshots_plan_built", "plan_id", "built_at"),
    )


class TwinBuildRun(Base):
    """One row per twin_builder invocation (mirrors PipelineRun)."""

    __tablename__ = "twin_build_runs"

    run_id = Column(String(32), primary_key=True, default=_new_run_id)
    started_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    completed_at = Column(DateTime(timezone=True))
    plans_total = Column(Integer, default=0)
    snapshots_written = Column(Integer, default=0)
    errors = Column(Text, default="[]")               # JSON list of strings
    status = Column(String, nullable=False, default="running")  # running|succeeded|failed


class FetchRun(Base):
    """One row per pipeline.py invocation, capturing what was scraped.

    Source distinguishes GHA cron (the 137 GHA-eligible plans) from local
    Task Scheduler. Local runs ended 2026-08-16; the WAF-blocked plans in
    data/waf_blocked_plans.json are now skipped everywhere.
    new_document_ids is a JSON list of Document.id values inserted between
    started_at and completed_at.
    """

    __tablename__ = "fetch_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    source = Column(String, nullable=False)                       # 'gha' | 'local'
    started_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    completed_at = Column(DateTime(timezone=True))
    status = Column(String, nullable=False, default="running")    # running | success | failed
    error_message = Column(Text)                                  # populated when status='failed'
    new_document_ids = Column(Text, default="[]")                 # JSON list of int Document.id

    __table_args__ = (
        Index("ix_fetch_runs_started_at", "started_at"),
    )


class PlanAssetClassPerformance(Base):
    """Latest asset-class return per plan, from whichever source is newest.

    Derived data, rebuilt by ``scripts/build_performance_view.py``. Nothing
    here is extracted fresh: it collates returns that already exist in
    ``cafr_performance`` and in ``summaries.performance_data``, the latter a
    by-product of ordinary summarising that nothing had ever surfaced --
    4,233 data points across 925 documents in 2026 alone.

    It is a table rather than a query because the source is not: the
    ``performance_data`` JSON is 2.2 MB across 2,087 summaries, and parsing
    it behind a 300-second Streamlit cache is the shape of the read that
    exhausted Neon's transfer quota on 2026-08-25 (see CLAUDE.md). Building
    it once per day and reading a few hundred small rows is the same answer
    for a thousandth of the egress.

    ``asset_class`` is canonical, via data/asset_class_mappings.json -- the
    same map the allocation views use, so "US Equities", "Domestic Equity"
    and "S&P 500" do not appear as three different things.
    """

    __tablename__ = "plan_asset_class_performance"

    id = Column(Integer, primary_key=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False, index=True)
    asset_class = Column(String(64), nullable=False)     # canonical key
    return_pct = Column(Float)
    period_label = Column(String(64))                    # 'FY2025', 'Q1 2026'...
    # What the number MEASURES, derived from period_label. Without this a
    # quarterly -1.98% sits in the same column as an annual 16.3% and reads
    # as a comparison. 27% of the first build was not an annual return:
    # quarters, fiscal-year-to-date, and 3/5/10-year annualised figures.
    #   'annual'  a fiscal year or a 1-year/12-month window -- comparable
    #   'quarter' | 'partial' | 'multi_year' | 'unclear' -- not comparable
    horizon = Column(String(16))
    as_of_date = Column(Date)
    source = Column(String(16), nullable=False)          # 'cafr' | 'board_doc'
    document_id = Column(Integer, ForeignKey("documents.id"))
    built_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    __table_args__ = (
        # Keyed on the document, not just the plan, because a plan can carry
        # two rows: its latest annual figures (comparable across plans) and
        # its latest figures of any kind (fresher, but perhaps a quarter or a
        # month). Both are useful and they answer different questions; forcing
        # one row per plan meant choosing between recency and comparability
        # for every plan in the corpus.
        # Horizon is part of the key: one board pack routinely reports a
        # fiscal-year total alongside quarterly asset-class figures, so
        # (plan, document, class) genuinely collides. Those are two different
        # measurements of the same class from the same paper, and both are
        # worth keeping.
        UniqueConstraint("plan_id", "document_id", "horizon", "asset_class",
                         name="uq_plan_doc_horizon_class"),
    )


class PlanAssetClassHorizon(Base):
    """Best available return per (plan, asset class, horizon), for the
    per-asset-class view -- the mirror of PlanAssetClassPerformance above:
    that table fixes the plan and shows every asset class; this one fixes
    the asset class and shows every plan, across quarter/1y/3y/5y/10y at
    once.

    It cannot be built from PlanAssetClassPerformance, and is not a
    redundant second copy of the same rows. pick_latest, which builds that
    table, deliberately prunes each plan down to at most two rows (its
    latest annual figure and its latest figure of any kind) so that a row
    reads as "this plan's return across asset classes" without silently
    mixing documents. That is exactly the information this view needs and
    does not have: a 3-year real-estate figure and a 10-year real-estate
    figure for the same plan are two different cells here, and pick_latest
    keeps at most one of them (whichever belongs to the single document it
    picked), discarding the horizons this table exists to show side by
    side.

    So this table is built from the same three collected sources
    (scripts/build_performance_view.py's collect_from_*) but with a
    different, finer selection rule -- see pick_best_per_cell there. A row
    HERE may mix documents across cells for the same plan; that is
    deliberate and does not contradict pick_latest's single-document rule,
    because the comparison this view runs is across plans within one asset
    class, not across asset classes within one plan, so a row was never
    claiming to be a portfolio in the first place. ``as_of_date`` is kept
    per cell (not just per row) so a reader can see what a row is mixing.

    ``horizon_key`` is the finer key from build_performance_view.horizon_key
    -- 'quarter', 'annual', '3y', '5y', '10y', etc -- not the coarser
    'horizon' column above, because 3-year and 10-year annualised figures
    are not comparable and must not share a column.

    Derived data, rebuilt wholesale by scripts/build_performance_view.py in
    the same run that rebuilds plan_asset_class_performance. Uniqueness on
    (plan_id, asset_class, horizon_key, period_end) IS the selection rule: one
    reading per cell **per quarter**, so the table holds history rather than
    only the latest state.

    **The schema of a derived table changes by drop-and-recreate**, not by an
    ALTER: everything here is rebuilt from summaries, section reads and CAFR
    extracts, none of which this table is the source of. `init_db()` alone
    will not do it -- `create_all` skips a table that already exists, so a
    column added here appears in the model and not in the database, and the
    first insert fails on the missing column. build_performance_view drops the
    table when its shape no longer matches.
    """

    __tablename__ = "plan_asset_class_horizon"

    id = Column(Integer, primary_key=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False, index=True)
    asset_class = Column(String(64), nullable=False)     # canonical key
    horizon_key = Column(String(16), nullable=False)      # 'quarter'|'annual'|'3y'|'5y'|'10y'...
    return_pct = Column(Float)
    period_label = Column(String(64))
    as_of_date = Column(Date)
    # The quarter the reported period ENDS in, as 'YYYYQn' -- derived from
    # period_label and as_of_date by queries.period_end_quarter, and stored
    # rather than recomputed because it is part of the key below.
    #
    # Adding it to the key is what turns this table from a snapshot into a
    # time series. Before, uniqueness was (plan, class, horizon) and the
    # builder kept only the most recent reading per cell -- so a plan with
    # both a 2025Q4 and a 2026Q1 private-equity figure kept only 2026Q1, and
    # asking the table for 2025Q4 found nothing for it. That is why a sweep
    # across 2025Q4 private equity showed 17 plans when 26 had reported one.
    period_end = Column(String(8), index=True)
    source = Column(String(16), nullable=False)          # 'cafr' | 'board_doc' | 'targeted_read'
    document_id = Column(Integer, ForeignKey("documents.id"))
    built_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint("plan_id", "asset_class", "horizon_key", "period_end",
                         name="uq_plan_class_horizon_period"),
    )


class DocumentCatalogue(Base):
    """What a document contains — not what it says.

    OCR bills per page, so reading an image-only board pack end to end costs
    the most for the documents least likely to repay it. This table holds the
    cheap answer instead: which of the narrow categories (allocation,
    performance, manager changes) appear, and roughly where. If something
    later needs the allocation table, this says which document and which
    pages, and only then is the rest read.

    Purely additive. Nothing here overwrites ``documents.extracted_text`` or
    any other stored material — a catalogue entry is built *from* that text
    and stored beside it.

    ``source`` records how the entry was built:

    - ``existing_text``  from text already stored, no OCR, no new reading
    - ``ocr_10pp``       image-only with no stored text: first 10 pages only

    One row per document. ``page_hints`` is free text as the source gave it
    ("Tab 7, pp. 340-372"); it is a pointer for a human or a later targeted
    read, not a parsed range.
    """

    __tablename__ = "document_catalogue"

    document_id = Column(Integer, ForeignKey("documents.id"), primary_key=True)
    contains = Column(Text)             # JSON list of matched categories
    sections = Column(Text)             # JSON list of contents/agenda entries
    page_hints = Column(Text)
    source = Column(String(32), nullable=False)
    model = Column(String(64))
    cost_usd = Column(Numeric(10, 6))
    built_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)


class DocumentSectionRead(Base):
    """Figures read from one located section of a document.

    Separate from ``summaries.performance_data``, which holds whatever the
    summariser happened to see in the ~50,000 characters it was given. This
    holds what a targeted read of the right slice found, and records which
    slice, so a disagreement between the two is investigable rather than
    mysterious.

    ``offset`` is a character position in ``documents.extracted_text`` at the
    time of the read. Unique with ``document_id`` so a re-run is a no-op
    rather than a second charge for the same passage.
    """

    __tablename__ = "document_section_read"

    id = Column(Integer, primary_key=True)
    document_id = Column(Integer, ForeignKey("documents.id"),
                         nullable=False, index=True)
    # "offset" is a reserved word in Postgres. SQLAlchemy quotes it, so the
    # column works, but hand-written SQL against this table must quote it too.
    offset = Column(Integer, nullable=False)
    heading = Column(String(200))
    returns_json = Column(Text)          # same shape as summaries.performance_data
    model = Column(String(64))
    cost_usd = Column(Numeric(10, 6))
    created_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    __table_args__ = (
        UniqueConstraint("document_id", "offset", name="uq_section_read"),
    )


class DocumentSkip(Base):
    """Documents the summarizer should permanently skip.

    Currently used only for Claude content-policy refusals (stop_reason
    ='refusal'), which are deterministic — retrying them just costs money.
    The reason field is open-ended for future cases (broken text, OCR-only
    PDFs, etc.). To un-skip a document, delete its row.
    """

    __tablename__ = "document_skips"

    document_id = Column(Integer, ForeignKey("documents.id"), primary_key=True)
    reason = Column(String, nullable=False)                       # e.g. 'refusal'
    detected_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    error_message = Column(Text)


class ExtractionDetail(Base):
    """Why a document isn't fully extracted — the index of recoverable work.

    One row per document that failed extraction or was only partially
    scanned, so those docs stay queryable and can be re-processed if the
    OCR gates loosen or a file reappears. Reasons:

    - ``file_missing``       no file at local_path (never downloaded / other machine)
    - ``unsupported_format`` extension we don't extract
    - ``not_a_pdf``          the bytes are not a PDF whatever the URL claimed.
                             A fetcher problem wearing an extraction problem's
                             clothes: 13 documents stored an HTML error or
                             redirect page under a .pdf name, and every one was
                             recorded ``ocr_empty`` -- asserting OCR had read a
                             scan and found nothing. Refetchable, and worth
                             refetching, because the plan may serve the real
                             file to a different client.
    - ``ocr_gate_doc_type``  empty text layer; doc_type isn't OCR-worthy
    - ``ocr_deferred``       empty text layer, doc_type *is* OCR-worthy, but
                             extraction ran with OCR off to avoid the spend.
                             The only reason here that is a funding decision
                             rather than a property of the document —
                             ``scripts/pending_spend.py`` prices these.
    - ``ocr_gate_page_cap``  empty text layer; over MAX_VISION_OCR_DOC_PAGES
    - ``ocr_empty``          vision OCR ran and the document genuinely yielded
                             no text. A claim about the document.
    - ``ocr_unavailable``    vision OCR was attempted and every page failed at
                             the API, so nothing was learned about the
                             document. The second reason here, with
                             ``ocr_deferred``, that is not a property of the
                             document — both are priced by
                             ``scripts/pending_spend.py`` and both are worth
                             retrying. Split out on 2026-08-31, when an
                             exhausted credit balance recorded 30 deferred
                             documents as ``ocr_empty`` and quietly removed
                             them from the backlog.
    - ``extract_empty``      non-PDF (docx) extraction produced no text
    - ``ocr_partial``        doc is ``done`` but OCR stopped at the per-page
                             cap — pages_ocred < pages_total

    ``run_extractor`` maintains rows automatically: upserted when extraction
    ends with a reason, deleted on a clean full extraction. Unlike
    ``DocumentSkip`` this table never blocks summarization.
    """

    __tablename__ = "extraction_details"

    document_id = Column(Integer, ForeignKey("documents.id"), primary_key=True)
    reason = Column(String, nullable=False)
    pages_total = Column(Integer)
    pages_ocred = Column(Integer)
    detected_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    error_message = Column(Text)


class PrunedDocument(Base):
    """URLs that were intentionally pruned from ``documents`` and must NOT be
    re-fetched.

    The fetcher's only dedup gate is row-presence in ``documents``, so deleting
    rows for size or housekeeping reasons (e.g. the 2026-05 pre-2026-agenda
    prune) caused the next pipeline run to re-discover the same URLs in plan
    listings and re-download them. This table is the durable memory of "we
    don't want this URL anymore." ``fetcher.run_fetcher`` consults it
    alongside ``document_exists``.

    To un-prune a URL (i.e. allow it back in), delete its row.
    """

    __tablename__ = "pruned_documents"

    id = Column(Integer, primary_key=True, autoincrement=True)
    url = Column(String, nullable=False, unique=True)
    plan_id = Column(String)                                  # context, nullable
    doc_type = Column(String)                                 # context, nullable
    meeting_date = Column(DateTime(timezone=True))                           # context, nullable
    pruned_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    reason = Column(String, nullable=False)                   # short tag, e.g. 'pre-2026-agenda-prune'

    __table_args__ = (
        Index("ix_pruned_documents_url", "url"),
    )


class IpsDocument(Base):
    """An Investment Policy Statement (IPS) PDF tracked per-plan.

    Versioning is content-hash based: (plan_id, content_hash) is unique, so
    a plan can have many rows over time as the IPS is updated. The same
    file served from a different URL still dedupes. Captures from the
    monthly refresh_ips.py run; older versions are kept for time-series
    analysis.
    """

    __tablename__ = "ips_documents"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    content_hash = Column(String(64), nullable=False)        # sha256 of the PDF bytes
    url = Column(String, nullable=False)                     # the URL we fetched it from
    filename = Column(String)
    local_path = Column(String)
    file_size_bytes = Column(Integer)
    fetched_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    extracted_text = Column(GzippedText)                     # for downstream scoring
    extraction_status = Column(String, default="pending")    # pending | done | failed
    page_count = Column(Integer)
    # Verification metadata from the LLM gate (Haiku 4.5 yes/no on first page)
    verification_verdict = Column(String)                    # yes | no | partial
    verification_confidence = Column(String)                 # high | medium | low
    verification_notes = Column(Text)

    __table_args__ = (
        UniqueConstraint("plan_id", "content_hash", name="uq_ips_plan_hash"),
        Index("ix_ips_plan_id", "plan_id"),
    )


class IpsRefreshLog(Base):
    """Per-plan outcome from each monthly IPS refresh run.

    Mirrors cafr_refresh_log: one row per plan per refresh_ips.py
    invocation. Status values:
      saved             — new IPS version detected and stored
      already_have      — content_hash already in DB, no change since last cycle
      no_candidates     — discovery found zero plausible URLs to try
      verification_failed — downloaded but Claude said this isn't an IPS
      url_failed        — every candidate URL failed to download
      validation_failed — file too small or not a real PDF
      error             — unexpected exception
    """
    __tablename__ = "ips_refresh_log"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    run_at = Column(DateTime(timezone=True), nullable=False)
    status = Column(String, nullable=False)
    url_tried = Column(String)
    discovery_source = Column(String)        # override | mine_existing | site_crawl
    document_id = Column(Integer, ForeignKey("ips_documents.id"))   # set when saved
    notes = Column(Text)

    __table_args__ = (
        Index("ix_ips_refresh_plan_run", "plan_id", "run_at"),
    )


# ---------------------------------------------------------------------------
# Meeting-video / recording tables
# ---------------------------------------------------------------------------
# Captures the directory of where each plan publishes meeting video — live
# stream and/or archived recordings — plus a per-recording row for download
# and alerting workflows. Designed to mirror the IPS pattern: discovery via
# mining existing extracted documents and site-crawling, optional LLM
# verification of candidates, idempotent on (platform, video_id) for the
# recordings themselves.

# Platform values used across the video tables. Kept loose (string column,
# not enum) so we can add new ones without a schema change.
VIDEO_PLATFORMS = (
    "youtube",     # YouTube channel or watch URL
    "vimeo",       # Vimeo channel/showcase or watch URL
    "granicus",    # granicus.com viewer (very common for muni/state)
    "swagit",      # swagit.com viewer
    "cablecast",   # cablecast.tv (Tightrope)
    "civicplus",   # civicplus / civicclerk video player
    "boxcast",     # boxcast.com livestream
    "zoom",        # public Zoom meeting / archive
    "facebook",    # FB live or page video
    "website",     # plan-hosted player on their own domain
    "other",
    "none",        # confirmed: this plan does NOT post video
    "unknown",     # not yet researched
)

# Canonical asset class taxonomy for twin v1 manager roster and allocations.
ASSET_CLASS_CANONICAL = (
    "public_equity_us",
    "public_equity_non_us",
    "public_equity_global",
    "fixed_income_core",
    "fixed_income_credit",
    "private_equity",
    "private_credit",
    "real_estate",
    "real_assets_infrastructure",
    "hedge_funds_absolute_return",
    "cash_short_term",
    "opportunistic_other",
    "total",
    "unmapped",
)


class PlanVideoSource(Base):
    """Where a given plan publishes meeting video.

    A plan can have multiple sources (e.g. a YouTube channel for full
    board meetings AND a Granicus archive for committee meetings), so
    this is a 1-to-many on plan_id rather than a column on Plan.

    Uniqueness is on (plan_id, platform, source_url): the same channel
    discovered twice (mining + crawl) collapses to one row, while a
    plan with two YouTube channels gets two rows. Discovery scripts
    upsert; manual edits are safe.
    """
    __tablename__ = "plan_video_sources"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    platform = Column(String, nullable=False)            # see VIDEO_PLATFORMS
    source_url = Column(String, nullable=False)          # archive/channel page
    channel_id = Column(String)                          # platform-native id (yt UC..., vimeo user id, granicus client)
    live_streamed = Column(Boolean)                      # does the plan stream meetings live? (None = unknown)
    recording_policy = Column(String)                    # 'always' | 'sometimes' | 'never' | 'unknown'
    typical_lag_days = Column(Integer)                   # observed lag between meeting and recording publish
    discovery_method = Column(String, nullable=False)    # 'override' | 'mined' | 'site_crawl' | 'manual'
    verification_verdict = Column(String)                # 'yes' | 'no' | 'partial' | null (not yet verified)
    verification_confidence = Column(String)             # 'high' | 'medium' | 'low'
    verification_notes = Column(Text)
    status = Column(String, nullable=False, default="active")  # 'active' | 'inactive' | 'broken'
    last_checked_at = Column(DateTime(timezone=True))                   # last time we polled this source for new recordings
    last_recording_seen_at = Column(DateTime(timezone=True))            # newest recording publish_at observed here
    notes = Column(Text)
    created_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    updated_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    plan = relationship("Plan")
    recordings = relationship("MeetingRecording", back_populates="video_source",
                              cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("plan_id", "platform", "source_url", name="uq_plan_video_source"),
        Index("ix_plan_video_source_plan", "plan_id"),
        Index("ix_plan_video_source_status", "status"),
    )


class MeetingRecording(Base):
    """One row per meeting recording (or live stream) we know about.

    Idempotency: (platform, video_id) is unique — the same YouTube video
    discovered via two different sources collapses to one row. video_id
    is the platform-native identifier (yt watch id, vimeo numeric id,
    granicus clip_id, etc.); video_url is the canonical viewer URL.

    download_status drives the Phase-2 downloader; alert_sent_at gates
    the Phase-3 notification. meeting_id is best-effort linkage to the
    existing meetings table — null until/unless we can match the
    recording to a board-meeting agenda by date.
    """
    __tablename__ = "meeting_recordings"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    video_source_id = Column(Integer, ForeignKey("plan_video_sources.id"))
    meeting_id = Column(Integer, ForeignKey("meetings.id"))
    platform = Column(String, nullable=False)            # see VIDEO_PLATFORMS
    video_id = Column(String, nullable=False)            # platform-native id
    video_url = Column(String, nullable=False)           # canonical viewer URL
    title = Column(String)
    description = Column(Text)
    thumbnail_url = Column(String)
    published_at = Column(DateTime(timezone=True))                      # platform-reported publish time
    meeting_date_inferred = Column(DateTime(timezone=True))             # parsed from title or filename
    duration_seconds = Column(Integer)
    is_livestream = Column(Boolean, default=False)       # ongoing or scheduled live event
    livestream_start = Column(DateTime(timezone=True))                  # scheduled start, when applicable

    # Downloader fields (Phase 2)
    download_status = Column(String, nullable=False, default="pending")
    # values: 'pending' | 'downloading' | 'done' | 'failed' | 'skipped' | 'unavailable'
    local_path = Column(String)
    file_size_bytes = Column(Integer)
    content_hash = Column(String(64))                    # sha256 of downloaded file
    download_attempts = Column(Integer, default=0)
    last_download_attempt_at = Column(DateTime(timezone=True))
    download_error = Column(Text)

    # Alerting fields (Phase 3)
    alert_sent_at = Column(DateTime(timezone=True))

    discovered_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    updated_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)

    plan = relationship("Plan")
    video_source = relationship("PlanVideoSource", back_populates="recordings")
    meeting = relationship("Meeting")

    __table_args__ = (
        UniqueConstraint("platform", "video_id", name="uq_meeting_recording_video"),
        Index("ix_meeting_recording_plan_pub", "plan_id", "published_at"),
        Index("ix_meeting_recording_download_status", "download_status"),
        Index("ix_meeting_recording_alert", "alert_sent_at"),
    )


class VideoRefreshLog(Base):
    """Per-plan-per-source outcome from each video refresh run.

    Mirrors ips_refresh_log / cafr_refresh_log. Status values:
      no_source           — plan has no active video source row
      checked_no_new      — polled the source, nothing new since last run
      new_recordings      — new recording rows were inserted
      fetch_failed        — could not load the source URL
      parse_failed        — loaded but couldn't extract recording list
      verification_failed — discovery candidate was rejected by LLM gate
      error               — unexpected exception
    """
    __tablename__ = "video_refresh_log"

    id = Column(Integer, primary_key=True, autoincrement=True)
    plan_id = Column(String, ForeignKey("plans.id"), nullable=False)
    video_source_id = Column(Integer, ForeignKey("plan_video_sources.id"))
    run_at = Column(DateTime(timezone=True), nullable=False)
    status = Column(String, nullable=False)
    recordings_found = Column(Integer, default=0)        # total seen on this poll
    recordings_new = Column(Integer, default=0)          # new rows inserted
    url_tried = Column(String)
    discovery_source = Column(String)                    # 'override' | 'mined' | 'site_crawl' | 'poll'
    notes = Column(Text)

    __table_args__ = (
        Index("ix_video_refresh_plan_run", "plan_id", "run_at"),
    )


class ApiUsage(Base):
    """One row per Claude API call: tokens, cost, and which job made it.

    Exists because ``message.usage`` was discarded on every call, so the only
    answer to "where does the money go" was a guess — and the guess in the
    design spec turned out to be wrong twice over (see
    docs/superpowers/plans/2026-08-24-api-spend-visibility.md).

    Rows are cheap: a few hundred a day at roughly 100 bytes each.
    """

    __tablename__ = "api_usage"

    id = Column(Integer, primary_key=True, autoincrement=True)
    occurred_at = Column(DateTime(timezone=True), default=utcnow, nullable=False)
    model = Column(String, nullable=False)
    # "summarize" | "ocr" | "cafr_extract" | "insights:monthly" | ...
    operation = Column(String, nullable=False)
    run_id = Column(String)          # fetch_runs.id, a period start, a doc id
    input_tokens = Column(Integer, nullable=False, default=0)
    output_tokens = Column(Integer, nullable=False, default=0)
    cache_write_tokens = Column(Integer, nullable=False, default=0)
    cache_read_tokens = Column(Integer, nullable=False, default=0)
    # Numeric, not Float: this is money and it gets summed.
    cost_usd = Column(Numeric(12, 6), nullable=False)

    __table_args__ = (
        Index("ix_api_usage_occurred", "occurred_at"),
        Index("ix_api_usage_operation", "operation", "occurred_at"),
    )


# ---------------------------------------------------------------------------
# Init / helpers
# ---------------------------------------------------------------------------

# --- Summary full-text search (SQLite FTS5) ---------------------------------
# External-content FTS5 index over the four searchable summary columns.
# Triggers keep it in sync with INSERTs/UPDATEs/DELETEs the ORM emits, and
# `_init_fts` backfills once the first time it sees an unpopulated index.
# Falls back to ILIKE in `search_summaries` if the SQLite build lacks FTS5.

_FTS_VIRTUAL_TABLE_SQL = """
CREATE VIRTUAL TABLE IF NOT EXISTS summaries_fts USING fts5(
    summary_text, key_topics, investment_actions, decisions,
    content='summaries', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);
"""

_FTS_TRIGGER_SQL = [
    """
    CREATE TRIGGER IF NOT EXISTS summaries_ai AFTER INSERT ON summaries BEGIN
        INSERT INTO summaries_fts(rowid, summary_text, key_topics,
                                  investment_actions, decisions)
        VALUES (new.id, new.summary_text, new.key_topics,
                new.investment_actions, new.decisions);
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS summaries_ad AFTER DELETE ON summaries BEGIN
        INSERT INTO summaries_fts(summaries_fts, rowid, summary_text,
                                  key_topics, investment_actions, decisions)
        VALUES ('delete', old.id, old.summary_text, old.key_topics,
                old.investment_actions, old.decisions);
    END;
    """,
    """
    CREATE TRIGGER IF NOT EXISTS summaries_au AFTER UPDATE ON summaries BEGIN
        INSERT INTO summaries_fts(summaries_fts, rowid, summary_text,
                                  key_topics, investment_actions, decisions)
        VALUES ('delete', old.id, old.summary_text, old.key_topics,
                old.investment_actions, old.decisions);
        INSERT INTO summaries_fts(rowid, summary_text, key_topics,
                                  investment_actions, decisions)
        VALUES (new.id, new.summary_text, new.key_topics,
                new.investment_actions, new.decisions);
    END;
    """,
]


logger = logging.getLogger(__name__)


def record_api_usage(model: str, usage,
                     batch: bool = False) -> Optional["ApiUsage"]:
    """Record one Claude call. Never raises.

    Measurement is subordinate to the work. A lost row costs a data point; an
    exception here would cost the summary, the CAFR extraction, or the day's
    briefing — all of which are expensive to redo and none of which care what
    they cost. Returns None on any failure, having logged it.

    Its own session, opened and closed immediately, because callers hold theirs
    across minutes of network I/O and Neon terminates a transaction left idle
    for five.

    ``batch`` prices the row at the Message Batches rate; see costs.cost_usd.
    """
    import costs
    try:
        cost = costs.cost_usd(model, usage, batch=batch)
        operation, run_id = costs.current_attribution()
        session = get_session()
        try:
            row = ApiUsage(
                model=model,
                operation=operation,
                run_id=run_id,
                input_tokens=getattr(usage, "input_tokens", 0) or 0,
                output_tokens=getattr(usage, "output_tokens", 0) or 0,
                cache_write_tokens=getattr(
                    usage, "cache_creation_input_tokens", 0) or 0,
                cache_read_tokens=getattr(
                    usage, "cache_read_input_tokens", 0) or 0,
                cost_usd=cost,
            )
            session.add(row)
            session.commit()
            session.refresh(row)
            session.expunge(row)
            return row
        finally:
            session.close()
    except Exception as exc:                     # noqa: BLE001 — see docstring
        logger.warning("API usage not recorded (%s): %s", model, exc)
        return None


def _fts_dialect_supported(bind) -> bool:
    """FTS5 is a SQLite feature. No other dialect has it, by any name.

    Checked explicitly rather than discovered by catching an exception,
    because the exception handlers here were written for "this SQLite build
    lacks FTS5" and would swallow "this is not SQLite" identically — leaving
    search silently degraded to substring matching on Postgres.
    """
    return bind.dialect.name == "sqlite"


def _init_fts(engine_) -> bool:
    """Create the FTS5 virtual table, sync triggers, and backfill once.

    Returns True when FTS5 is set up, False when it is unavailable — either
    because the engine is not SQLite, or because this SQLite build lacks the
    FTS5 module. Callers fall back to ILIKE search. Both cases are logged;
    neither is silent.
    """
    if not _fts_dialect_supported(engine_):
        logger.warning(
            "Full-text search index not created: FTS5 is SQLite-only and this "
            "engine is '%s'. Search will fall back to unranked substring "
            "matching until a dialect-native index exists.",
            engine_.dialect.name)
        return False

    with engine_.begin() as conn:
        try:
            conn.exec_driver_sql(_FTS_VIRTUAL_TABLE_SQL)
        except OperationalError as exc:
            logger.warning(
                "This SQLite build lacks FTS5 (%s). Falling back to substring "
                "search.", exc)
            return False
        for stmt in _FTS_TRIGGER_SQL:
            conn.exec_driver_sql(stmt)
        row = conn.exec_driver_sql(
            "SELECT (SELECT COUNT(*) FROM summaries_fts), "
            "       (SELECT COUNT(*) FROM summaries)"
        ).fetchone()
        fts_count, src_count = row[0], row[1]
        if fts_count == 0 and src_count > 0:
            conn.exec_driver_sql(
                "INSERT INTO summaries_fts(rowid, summary_text, key_topics, "
                "                          investment_actions, decisions) "
                "SELECT id, summary_text, key_topics, "
                "       investment_actions, decisions FROM summaries"
            )
        return True


def init_db():
    """Create all tables if they don't exist."""
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    Base.metadata.create_all(engine)
    _init_fts(engine)
    _init_pg_search_index(engine)


def get_session() -> Session:
    return SessionLocal()


def upsert_plan(session: Session, plan_data: dict) -> Plan:
    """Insert the plan, or bring an existing row in line with the registry.

    ``data/known_plans.json`` is the source of truth for these columns. Only
    keys present in ``plan_data`` are written, so a partial dict never blanks
    a column. Before 2026-10-14 this only inserted, and registry fixes
    (fiscal_year_end, moved websites) never reached the database.
    """
    fields = {k: v for k, v in plan_data.items()
              if k in Plan.__table__.columns.keys()}
    plan = session.get(Plan, plan_data["id"])
    if plan is None:
        plan = Plan(**fields)
        session.add(plan)
    else:
        for k, v in fields.items():
            if k != "id" and getattr(plan, k) != v:
                setattr(plan, k, v)
    return plan


def get_or_create_meeting(session: Session, plan_id: str, meeting_date: Optional[datetime],
                           meeting_type: str, title: str = None,
                           source_url: str = None) -> Meeting:
    q = session.query(Meeting).filter_by(plan_id=plan_id, meeting_date=meeting_date,
                                          meeting_type=meeting_type)
    meeting = q.first()
    if meeting is None:
        meeting = Meeting(plan_id=plan_id, meeting_date=meeting_date,
                          meeting_type=meeting_type, title=title, source_url=source_url)
        session.add(meeting)
        session.flush()
    return meeting


def document_exists(session: Session, url: str) -> bool:
    return session.query(Document).filter_by(url=url).first() is not None


def document_pruned(session: Session, url: str) -> bool:
    return session.query(PrunedDocument).filter_by(url=url).first() is not None


def get_unextracted_documents(session: Session) -> list[Document]:
    return session.query(Document).filter_by(extraction_status="pending").all()


def summary_exists_for_hash(session: Session, text_hash: str) -> Summary | None:
    """Return an existing Summary with the same text hash, or None."""
    return session.query(Summary).filter_by(text_hash=text_hash).first()


def get_unsummarized_documents(session: Session) -> list[Document]:
    # undefer: the summariser reads extracted_text for every document this
    # returns, so leaving it lazy would trade one query for N+1 round trips
    # against Neon. Same bytes either way -- this just fetches them once.
    return (
        session.query(Document)
        .options(undefer(Document.extracted_text))
        .filter(Document.extraction_status == "done")
        .filter(~Document.id.in_(
            session.query(Summary.document_id)
        ))
        .filter(~Document.id.in_(
            session.query(DocumentSkip.document_id)
        ))
        .all()
    )


def get_new_meetings(session: Session, days: int = 7) -> list[dict]:
    """
    Return meetings that have documents downloaded within the last N days.
    Groups by (plan_id, meeting_date). For each meeting returns:
      plan, meeting_date, agenda_doc, agenda_summary, all_docs
    Sorted by meeting_date descending.

    Filters applied:
      - Excludes doc_type IN ('cafr', 'performance') — CAFRs and stand-alone
        performance reports aren't meetings; they get FY-end stamps that
        otherwise pollute the meeting feed.
      - Caps meeting_date at today + 60 days. Real forward-scheduled board
        meetings (next ~2 months) stay visible; far-future parse errors
        (Dec 31 FY stamps, multi-year workplans) drop out.
    """
    cutoff = utcnow() - timedelta(days=days)
    future_cap = utcnow() + timedelta(days=60)
    recent_docs = (
        session.query(Document)
        .filter(Document.downloaded_at >= cutoff)
        .filter(Document.doc_type.notin_(NON_MEETING_DOC_TYPES))
        .filter((Document.meeting_date.is_(None)) |
                (Document.meeting_date <= future_cap))
        .order_by(Document.meeting_date.desc().nullslast(),
                  Document.plan_id, Document.id)
        .all()
    )

    # Group by (plan_id, meeting_date)
    seen: dict[tuple, dict] = {}
    for doc in recent_docs:
        key = (doc.plan_id, doc.meeting_date)
        if key not in seen:
            plan = session.get(Plan, doc.plan_id)
            seen[key] = {
                "plan": plan,
                "meeting_date": doc.meeting_date,
                "all_docs": [],
                "agenda_doc": None,
                "agenda_summary": None,
            }
        seen[key]["all_docs"].append(doc)
        # Prefer agenda; fall back to board_pack
        entry = seen[key]
        if doc.doc_type == "agenda":
            entry["agenda_doc"] = doc
        elif entry["agenda_doc"] is None and doc.doc_type in ("board_pack", "minutes"):
            entry["agenda_doc"] = doc

    # Attach summaries
    for entry in seen.values():
        if entry["agenda_doc"]:
            entry["agenda_summary"] = (
                session.query(Summary)
                .filter_by(document_id=entry["agenda_doc"].id)
                .first()
            )

    # plan id breaks the tie: a dozen plans can share a meeting date, and
    # sorting on the date alone leaves their order to whatever the query
    # happened to return -- which the two backends do not agree on.
    return sorted(
        seen.values(),
        key=lambda e: (sort_key(e["meeting_date"]),
                       e["plan"].id if e["plan"] else ""),
        reverse=True)


# Characters that have meaning in an FTS5 MATCH expression. We strip them
# from user input and rebuild a safe AND-of-quoted-tokens query — users get
# multi-term ranked search without having to learn FTS5 syntax.
_FTS_STRIP_RE = re.compile(r'[\"\*\(\):\^]')


def _build_fts_match(query: str) -> Optional[str]:
    """Turn raw user input into a safe FTS5 MATCH expression.

    Each whitespace-separated token becomes a quoted string-literal term
    (so reserved words like AND/OR/NOT pass through as plain terms) and
    the tokens are AND-joined. Returns None if nothing usable remains.
    """
    if not query:
        return None
    cleaned = _FTS_STRIP_RE.sub(" ", query).strip()
    tokens = [t for t in cleaned.split() if t]
    if not tokens:
        return None
    return " ".join(f'"{t}"' for t in tokens)


def _ilike_search_query(session: Session, query: str, plan_id: Optional[str]):
    """Legacy substring search — used as the FTS5 fallback path."""
    q = (
        session.query(Document, Summary)
        .join(Summary, Document.id == Summary.document_id)
        .filter(Summary.summary_text.ilike(f"%{query}%") |
                Summary.key_topics.ilike(f"%{query}%") |
                Summary.investment_actions.ilike(f"%{query}%"))
    )
    if plan_id:
        q = q.filter(Document.plan_id == plan_id)
    return q


_PG_TSVECTOR = (
    "to_tsvector('english', "
    "coalesce(s.summary_text,'') || ' ' || coalesce(s.key_topics,'') || ' ' || "
    "coalesce(s.investment_actions,'') || ' ' || coalesce(s.decisions,''))"
)


def _pg_search_ids(session: Session, query: str, plan_id: Optional[str],
                   limit: Optional[int]) -> Optional[list[int]]:
    """Ranked summary ids on Postgres, or None if this is not Postgres.

    websearch_to_tsquery accepts quoted phrases and -exclusions without
    teaching anyone a query syntax, and never raises on malformed input —
    unlike to_tsquery, which is why it is used here.
    """
    if session.get_bind().dialect.name != "postgresql":
        return None
    sql = (
        f"SELECT s.id FROM summaries s "
        f"JOIN documents d ON d.id = s.document_id "
        f"WHERE {_PG_TSVECTOR} @@ websearch_to_tsquery('english', :q) "
    )
    params = {"q": query}
    if plan_id:
        sql += "AND d.plan_id = :pid "
        params["pid"] = plan_id
    # NULLS LAST is explicit because the engines disagree by default:
    # Postgres sorts NULLs first under DESC, SQLite sorts them last. Without
    # it, dual-running the two databases produces visibly different orders
    # for documents that have no meeting_date.
    sql += (f"ORDER BY ts_rank_cd({_PG_TSVECTOR}, "
            f"websearch_to_tsquery('english', :q)) DESC, "
            f"d.meeting_date DESC NULLS LAST")
    if limit is not None:
        sql += " LIMIT :lim"
        params["lim"] = limit
    return [r[0] for r in session.execute(text(sql), params).fetchall()]


def _pg_search_count(session: Session, query: str,
                     plan_id: Optional[str]) -> Optional[int]:
    """Number of matching summaries on Postgres, or None if not Postgres.

    Deliberately not ``len(_pg_search_ids(...))``: that materialises every
    matching id and pays ts_rank_cd on all of them just to discard the list.
    A bare COUNT(*) with no ORDER BY and no LIMIT answers the same question.
    Returning 0 (not None) for a Postgres query with no matches is what keeps
    the caller from silently falling through to the ILIKE path.
    """
    if session.get_bind().dialect.name != "postgresql":
        return None
    sql = (
        f"SELECT COUNT(*) FROM summaries s "
        f"JOIN documents d ON d.id = s.document_id "
        f"WHERE {_PG_TSVECTOR} @@ websearch_to_tsquery('english', :q) "
    )
    params = {"q": query}
    if plan_id:
        sql += "AND d.plan_id = :pid"
        params["pid"] = plan_id
    return session.execute(text(sql), params).scalar() or 0


def search_summaries(session: Session, query: str, plan_id: str = None,
                     limit: int = 20) -> list[tuple[Document, Summary]]:
    """Ranked full-text search across summary_text, key_topics,
    investment_actions, and decisions.

    Uses SQLite FTS5 with bm25 ranking when available; falls back to the
    legacy ILIKE substring scan if FTS5 is missing or the query reduces to
    nothing after sanitisation. Tied bm25 scores break by meeting_date desc.
    On Postgres, uses a tsvector/GIN ranked search instead.
    """
    if not query or not query.strip():
        return []
    pg_ids = _pg_search_ids(session, query, plan_id, limit)
    if pg_ids is not None:
        if not pg_ids:
            return []
        order = {sid: i for i, sid in enumerate(pg_ids)}
        pairs = (
            session.query(Document, Summary)
            .join(Summary, Document.id == Summary.document_id)
            .filter(Summary.id.in_(pg_ids))
            .all()
        )
        pairs.sort(key=lambda p: order[p[1].id])
        return pairs
    match = _build_fts_match(query)
    if match is not None and _fts_dialect_supported(session.get_bind()):
        sql = (
            "SELECT s.id "
            "FROM summaries_fts f "
            "JOIN summaries s ON s.id = f.rowid "
            "JOIN documents d ON d.id = s.document_id "
            "WHERE summaries_fts MATCH :match "
        )
        params = {"match": match, "lim": limit}
        if plan_id:
            sql += "AND d.plan_id = :pid "
            params["pid"] = plan_id
        sql += "ORDER BY bm25(summaries_fts), d.meeting_date DESC LIMIT :lim"
        try:
            rows = session.execute(text(sql), params).fetchall()
        except OperationalError as exc:
            # A SQLite build without FTS5. Any other failure is a real bug and
            # must surface rather than masquerade as "no full-text index".
            logger.warning("FTS5 query failed, using substring search: %s", exc)
            rows = None
        if rows is not None:
            ids = [r[0] for r in rows]
            if not ids:
                return []
            order = {sid: i for i, sid in enumerate(ids)}
            pairs = (
                session.query(Document, Summary)
                .join(Summary, Document.id == Summary.document_id)
                .filter(Summary.id.in_(ids))
                .all()
            )
            pairs.sort(key=lambda p: order[p[1].id])
            return pairs

    return (
        _ilike_search_query(session, query, plan_id)
        .order_by(Document.meeting_date.desc())
        .limit(limit)
        .all()
    )


def count_search_summaries(session: Session, query: str,
                           plan_id: str = None) -> int:
    """Total matching documents for a search query, ignoring the row limit.

    Mirrors ``search_summaries`` so the count and the paged results stay
    consistent across both the FTS5 and ILIKE paths.
    """
    if not query or not query.strip():
        return 0
    pg_count = _pg_search_count(session, query, plan_id)
    if pg_count is not None:
        return pg_count
    match = _build_fts_match(query)
    if match is not None and _fts_dialect_supported(session.get_bind()):
        sql = (
            "SELECT COUNT(*) "
            "FROM summaries_fts f "
            "JOIN summaries s ON s.id = f.rowid "
            "JOIN documents d ON d.id = s.document_id "
            "WHERE summaries_fts MATCH :match "
        )
        params = {"match": match}
        if plan_id:
            sql += "AND d.plan_id = :pid"
            params["pid"] = plan_id
        try:
            return session.execute(text(sql), params).scalar() or 0
        except OperationalError as exc:
            logger.warning("FTS5 count failed, using substring search: %s", exc)
            pass

    return _ilike_search_query(session, query, plan_id).count()


def get_twin_snapshot(session: Session, plan_id: str,
                      as_of: "datetime | None" = None) -> "TwinSnapshot | None":
    """Latest twin snapshot for a plan, optionally as known at ``as_of``."""
    q = session.query(TwinSnapshot).filter(TwinSnapshot.plan_id == plan_id)
    if as_of is not None:
        q = q.filter(TwinSnapshot.built_at <= as_of)
    return q.order_by(TwinSnapshot.built_at.desc(), TwinSnapshot.id.desc()).first()


def get_twin_index(session: Session) -> list[dict]:
    """Latest twin snapshot metadata per plan, in one query.

    Deliberately selects only the light columns — never ``facets``, whose
    per-row gunzip made the naive per-plan loop the twin index's cost.
    Plans without a snapshot are omitted.
    """
    import json as _json

    latest_id = (
        session.query(TwinSnapshot.id)
        .filter(TwinSnapshot.plan_id == Plan.id)
        .order_by(TwinSnapshot.built_at.desc(), TwinSnapshot.id.desc())
        .limit(1)
        .correlate(Plan)
        .scalar_subquery()
    )
    rows = (
        session.query(
            Plan.id, Plan.name, Plan.abbreviation, Plan.state,
            Plan.aum_billions,
            TwinSnapshot.built_at, TwinSnapshot.schema_version,
            TwinSnapshot.completeness, TwinSnapshot.freshness,
        )
        .join(TwinSnapshot, TwinSnapshot.id == latest_id)
        .order_by(Plan.id)
        .all()
    )
    return [{
        "plan_id": r[0], "name": r[1], "abbreviation": r[2], "state": r[3],
        "aum_billions": r[4], "built_at": r[5], "schema_version": r[6],
        "completeness": _json.loads(r[7] or "{}"),
        "freshness": _json.loads(r[8] or "{}"),
    } for r in rows]


def aggregate_managers(session: Session) -> list[dict]:
    """Aggregate manager mentions across every Summary's investment_actions.

    Returns one dict per distinct raw manager string, with mention count,
    distinct plan count, action-type breakdown, first/latest meeting date,
    and the doc_ids it appeared in. Sorted by mention_count descending.

    Bad inputs (empty manager strings, malformed JSON) are silently
    skipped — the consumer shouldn't have to defensive-code around them.
    """
    import json
    from collections import defaultdict

    by_name: dict[str, dict] = defaultdict(
        lambda: {
            "raw_name": "",
            "mention_count": 0,
            "plan_ids": set(),
            "doc_ids": set(),
            "action_types": defaultdict(int),
            "first_meeting": None,
            "latest_meeting": None,
        }
    )

    rows = (
        session.query(Summary, Document)
        .join(Document, Summary.document_id == Document.id)
        .filter(Summary.investment_actions.isnot(None))
        .all()
    )
    for sm, doc in rows:
        try:
            actions = json.loads(sm.investment_actions or "[]")
        except (ValueError, TypeError):
            continue
        if not actions:
            continue
        for a in actions:
            raw = (a.get("manager") or "").strip()
            if not raw:
                continue
            entry = by_name[raw]
            entry["raw_name"] = raw
            entry["mention_count"] += 1
            entry["plan_ids"].add(doc.plan_id)
            entry["doc_ids"].add(doc.id)
            action_type = (a.get("action") or "other").lower()
            entry["action_types"][action_type] += 1
            md = doc.meeting_date
            if md:
                if entry["first_meeting"] is None or md < entry["first_meeting"]:
                    entry["first_meeting"] = md
                if entry["latest_meeting"] is None or md > entry["latest_meeting"]:
                    entry["latest_meeting"] = md

    # Convert sets to sorted lists / counts for stable output
    out = []
    for entry in by_name.values():
        out.append({
            "raw_name": entry["raw_name"],
            "mention_count": entry["mention_count"],
            "plan_count": len(entry["plan_ids"]),
            "plan_ids": sorted(entry["plan_ids"]),
            "doc_ids": sorted(entry["doc_ids"]),
            "action_types": dict(entry["action_types"]),
            "first_meeting": entry["first_meeting"],
            "latest_meeting": entry["latest_meeting"],
        })
    out.sort(key=lambda r: -r["mention_count"])
    return out


def get_documents_pending_rfp_extraction(
    session: Session,
    prompt_version: str = RFP_PROMPT_VERSION,
    plan_ids: list[str] | None = None,
) -> list[Document]:
    """
    Documents that have been text-extracted but not yet processed by the RFP
    pipeline at the current prompt version. Re-running the orchestrator after
    a prompt bump picks up everything automatically.
    """
    from sqlalchemy import select
    already_diagnosed = (
        select(DocumentHealth.document_id)
        .where(DocumentHealth.prompt_version == prompt_version)
        .distinct()
    )
    q = (
        session.query(Document)
        .filter(Document.extraction_status == "done")
        .filter(~Document.id.in_(already_diagnosed))
    )
    if plan_ids:
        q = q.filter(Document.plan_id.in_(plan_ids))
    return q.order_by(Document.meeting_date.desc().nullslast()).all()


def upsert_rfp_record(
    session: Session,
    *,
    rfp_id: str,
    document_id: int,
    plan_id: str,
    record_json: str,
    extraction_confidence: float,
    prompt_version: str = RFP_PROMPT_VERSION,
) -> RFPRecord:
    """Insert or update an RFP record by deterministic rfp_id."""
    existing = session.get(RFPRecord, rfp_id)
    needs_review = extraction_confidence < RFP_REVIEW_CONFIDENCE_THRESHOLD
    if existing is None:
        existing = RFPRecord(
            rfp_id=rfp_id,
            document_id=document_id,
            plan_id=plan_id,
            record=record_json,
            extraction_confidence=extraction_confidence,
            needs_review=needs_review,
            prompt_version=prompt_version,
        )
        session.add(existing)
    else:
        existing.document_id = document_id
        existing.plan_id = plan_id
        existing.record = record_json
        existing.extraction_confidence = extraction_confidence
        existing.needs_review = needs_review
        existing.prompt_version = prompt_version
        existing.extracted_at = _utcnow()
    return existing


def upsert_document_health(
    session: Session,
    *,
    document_id: int,
    verdict: str,
    blank_pages: int,
    scanned_pages: int,
    garbled_pages: int,
    task_relevant_pages: int,
    structure_score: float,
    rationale_json: str,
    prompt_version: str = RFP_PROMPT_VERSION,
) -> DocumentHealth:
    existing = session.get(DocumentHealth, (document_id, prompt_version))
    if existing is None:
        existing = DocumentHealth(
            document_id=document_id,
            prompt_version=prompt_version,
        )
        session.add(existing)
    existing.stage1_verdict = verdict
    existing.blank_pages = blank_pages
    existing.scanned_pages = scanned_pages
    existing.garbled_pages = garbled_pages
    existing.task_relevant_pages = task_relevant_pages
    existing.structure_score = structure_score
    existing.rationale = rationale_json
    existing.evaluated_at = _utcnow()
    return existing


if __name__ == "__main__":
    init_db()
    print(f"Database initialised at {DB_PATH}")

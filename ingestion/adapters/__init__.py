"""Pluggable domain adapter & validator registry for public financial APIs.

Convention for collision-free parallel/sequential domain modules:
- SEC EDGAR (`domain = 'sec_edgar'`):
  - API client: `ingestion/clients/sec_edgar.py`
  - Validators: `ingestion/validators/sec_rules.py`
  - Optional adapter: `ingestion/adapters/sec_edgar.py` (`ADAPTER`)
- FDIC BankFind (`domain = 'fdic'`):
  - API client: `ingestion/clients/fdic.py`
  - Validators: `ingestion/validators/fdic_rules.py`
  - Optional adapter: `ingestion/adapters/fdic.py` (`ADAPTER`)
- CFPB Consumer Complaints (`domain = 'cfpb'`):
  - API client: `ingestion/clients/cfpb.py`
  - Validators: `ingestion/validators/cfpb_rules.py`
  - Optional adapter: `ingestion/adapters/cfpb.py` (`ADAPTER`)
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
import importlib
import importlib.util
from typing import Any, Protocol

import pandas as pd
import psycopg

from ingestion.config import Settings
from ingestion.validators.rules import ValidationOutcome

PublicSourceValidatorFn = Callable[
    [pd.DataFrame, str, psycopg.Connection, datetime | None],
    ValidationOutcome,
]


@dataclass(frozen=True)
class PublicFetchResult:
    """Standardized payload returned by a public API client for a single Bronze source table."""

    source_name: str
    source_endpoint: str
    records: list[dict[str, Any]]
    rows_fetched: int
    watermark_from: datetime | None = None
    watermark_to: datetime | None = None
    watermark_cursor: str | None = None
    metadata: dict[str, Any] = field(default_factory=dict)


class PublicDomainAdapter(Protocol):
    """Protocol implemented by each public data domain (sec_edgar, fdic, cfpb)."""

    domain: str
    dag_id: str
    dbt_tag: str
    sources: tuple[str, ...]

    def fetch(
        self,
        settings: Settings,
        conn: psycopg.Connection,
        *,
        incremental: bool = True,
        **options: Any,
    ) -> list[PublicFetchResult]:
        """Fetch raw records from the live public API using committed watermarks when incremental."""

    def validate(
        self,
        source_name: str,
        bronze_df: pd.DataFrame,
        batch_id: str,
        conn: psycopg.Connection,
        watermark_cutoff: datetime | None = None,
    ) -> ValidationOutcome:
        """Validate and normalize a Bronze DataFrame into a Silver ValidationOutcome."""


DOMAIN_SPECS: dict[str, dict[str, Any]] = {
    "sec_edgar": {
        "dag_id": "finvault_sec_edgar_pipeline",
        "dbt_tag": "sec_edgar",
        "sources": ("sec_submissions", "sec_companyfacts"),
        "adapter_module": "ingestion.adapters.sec_edgar",
        "validator_module": "ingestion.validators.sec_rules",
    },
    "fdic": {
        "dag_id": "finvault_fdic_pipeline",
        "dbt_tag": "fdic",
        "sources": ("fdic_institutions", "fdic_financials"),
        "adapter_module": "ingestion.adapters.fdic",
        "validator_module": "ingestion.validators.fdic_rules",
    },
    "cfpb": {
        "dag_id": "finvault_cfpb_pipeline",
        "dbt_tag": "cfpb",
        "sources": ("cfpb_complaints",),
        "adapter_module": "ingestion.adapters.cfpb",
        "validator_module": "ingestion.validators.cfpb_rules",
    },
}

SOURCE_TO_DOMAIN: dict[str, str] = {
    src: domain for domain, spec in DOMAIN_SPECS.items() for src in spec["sources"]
}

_REGISTERED_ADAPTERS: dict[str, PublicDomainAdapter] = {}
_REGISTERED_VALIDATORS: dict[str, PublicSourceValidatorFn] = {}


def register_domain_adapter(adapter: PublicDomainAdapter) -> None:
    """Explicitly register a domain adapter instance."""
    _REGISTERED_ADAPTERS[adapter.domain] = adapter


def register_source_validator(source_name: str, validator_fn: PublicSourceValidatorFn) -> None:
    """Explicitly register a source validator callable."""
    _REGISTERED_VALIDATORS[source_name] = validator_fn


def get_domain_adapter(domain: str) -> PublicDomainAdapter:
    """Resolve a domain adapter by name, lazily importing its dedicated module if available."""
    if domain in _REGISTERED_ADAPTERS:
        return _REGISTERED_ADAPTERS[domain]
    spec = DOMAIN_SPECS.get(domain)
    if spec is None:
        raise KeyError(f"Unknown public data domain '{domain}'.")
    mod_name = spec["adapter_module"]
    if importlib.util.find_spec(mod_name) is not None:
        mod = importlib.import_module(mod_name)
        adapter = getattr(mod, "ADAPTER", None)
        if adapter is not None:
            _REGISTERED_ADAPTERS[domain] = adapter
            return adapter
    raise LookupError(f"Public domain adapter '{domain}' ({mod_name}) is not installed yet.")


def get_source_validator(source_name: str) -> PublicSourceValidatorFn:
    """Resolve a Bronze->Silver validator callable for a public source_name."""
    if source_name in _REGISTERED_VALIDATORS:
        return _REGISTERED_VALIDATORS[source_name]

    domain = SOURCE_TO_DOMAIN.get(source_name)
    if domain is not None:
        # First check if a domain adapter is available
        adapter_mod_name = DOMAIN_SPECS[domain]["adapter_module"]
        if importlib.util.find_spec(adapter_mod_name) is not None:
            mod = importlib.import_module(adapter_mod_name)
            adapter = getattr(mod, "ADAPTER", None)
            if adapter is not None:
                return lambda df, bid, conn, wm: adapter.validate(source_name, df, bid, conn, wm)

        # Otherwise check the domain's dedicated validator module (`VALIDATORS` dict or `validate_<source>`)
        val_mod_name = DOMAIN_SPECS[domain]["validator_module"]
        if importlib.util.find_spec(val_mod_name) is not None:
            vmod = importlib.import_module(val_mod_name)
            validators_map = getattr(vmod, "VALIDATORS", None)
            if isinstance(validators_map, dict) and source_name in validators_map:
                fn = validators_map[source_name]
                _REGISTERED_VALIDATORS[source_name] = fn
                return fn
            fn_by_name = getattr(vmod, f"validate_{source_name}", None)
            if callable(fn_by_name):
                _REGISTERED_VALIDATORS[source_name] = fn_by_name
                return fn_by_name

    raise LookupError(f"No validator registered or discovered for public source '{source_name}'.")

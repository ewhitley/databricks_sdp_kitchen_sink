"""YAML configuration helpers for configuration-driven ("metaprogrammed") pipelines.

Everything here is plain Python (no Spark), so it can be unit tested locally with pytest and
reused by any pipeline or job. Pipelines call these functions *at graph-definition time* to decide
which tables, expectations, and flows to declare.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from typing import Any, Iterable

import yaml

_VALID_ACTIONS = {"warn", "drop", "fail"}
_IDENT = re.compile(r"^[a-z][a-z0-9_]*$")


def load_yaml(path: str) -> dict[str, Any]:
    """Load a YAML file. Paths under /Workspace are readable from serverless pipelines and jobs."""
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def config_path(config_dir: str, *parts: str) -> str:
    return os.path.join(config_dir, *parts)


# ---------------------------------------------------------------------------
# Data quality rules  (config/quality_rules.yml)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Rule:
    name: str
    expr: str
    action: str = "warn"
    description: str = ""

    def __post_init__(self) -> None:
        if self.action not in _VALID_ACTIONS:
            raise ValueError(f"Rule {self.name!r}: action must be one of {_VALID_ACTIONS}, got {self.action!r}")
        if not _IDENT.match(self.name):
            raise ValueError(f"Rule name {self.name!r} must be snake_case")


@dataclass
class TableRules:
    table: str
    rules: list[Rule] = field(default_factory=list)
    quarantine: bool = False

    def by_action(self, action: str) -> dict[str, str]:
        """{rule_name: sql_expr} for one action, in the shape `@dp.expect_all*` wants."""
        return {r.name: r.expr for r in self.rules if r.action == action}

    def quarantine_predicate(self) -> str | None:
        """SQL predicate that is TRUE for rows that violate any *drop* rule.

        Used to route the rows an `expect_all_or_drop` would silently discard into a quarantine
        table instead, so analysts can see and fix them. NULL-safe: a NULL result counts as a violation,
        the same way expectations treat it.
        """
        drop_rules = [r.expr for r in self.rules if r.action == "drop"]
        if not drop_rules:
            return None
        return " OR ".join(f"NOT coalesce(({e}), false)" for e in drop_rules)


def parse_quality_rules(doc: dict[str, Any]) -> dict[str, TableRules]:
    out: dict[str, TableRules] = {}
    for table, spec in (doc.get("tables") or {}).items():
        rules = [Rule(**r) for r in spec.get("rules", [])]
        names = [r.name for r in rules]
        dupes = {n for n in names if names.count(n) > 1}
        if dupes:
            raise ValueError(f"{table}: duplicate rule names {sorted(dupes)}")
        out[table] = TableRules(table=table, rules=rules, quarantine=bool(spec.get("quarantine", False)))
    return out


# ---------------------------------------------------------------------------
# Research cohorts  (config/cohorts.yml)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Cohort:
    name: str
    title: str
    icd10_prefixes: tuple[str, ...]
    min_age: int = 18
    max_age: int = 120
    min_dx_claims: int = 2
    lookback_days: int = 730
    exclude_icd10_prefixes: tuple[str, ...] = ()
    trial_search_terms: tuple[str, ...] = ()
    recruiting_departments: tuple[str, ...] = ()
    enabled: bool = True

    def __post_init__(self) -> None:
        if not _IDENT.match(self.name):
            raise ValueError(f"Cohort name {self.name!r} must be snake_case (it becomes a table name)")
        if not self.icd10_prefixes:
            raise ValueError(f"Cohort {self.name!r} needs at least one icd10 prefix")
        if self.min_age > self.max_age:
            raise ValueError(f"Cohort {self.name!r}: min_age > max_age")

    @property
    def table_name(self) -> str:
        return f"cohort_{self.name}"

    def dx_predicate(self, column: str = "diagnosis_code") -> str:
        """SQL predicate matching any configured ICD-10 prefix (codes are stored without dots)."""
        inc = " OR ".join(f"{column} LIKE '{_clean_code(p)}%'" for p in self.icd10_prefixes)
        if not self.exclude_icd10_prefixes:
            return f"({inc})"
        exc = " OR ".join(f"{column} LIKE '{_clean_code(p)}%'" for p in self.exclude_icd10_prefixes)
        return f"(({inc}) AND NOT ({exc}))"


def _clean_code(code: str) -> str:
    c = code.replace(".", "").upper().strip()
    if not re.match(r"^[A-Z0-9]+$", c):
        raise ValueError(f"Invalid ICD-10 prefix {code!r}")
    return c


def _as_tuple(v: Any) -> tuple:
    if v is None:
        return ()
    if isinstance(v, str):
        return (v,)
    return tuple(v)


def parse_cohorts(doc: dict[str, Any], include_disabled: bool = False) -> list[Cohort]:
    cohorts = []
    for name, spec in (doc.get("cohorts") or {}).items():
        spec = dict(spec)
        for k in ("icd10_prefixes", "exclude_icd10_prefixes", "trial_search_terms", "recruiting_departments"):
            spec[k] = _as_tuple(spec.get(k))
        c = Cohort(name=name, **spec)
        if c.enabled or include_disabled:
            cohorts.append(c)
    return cohorts


# ---------------------------------------------------------------------------
# Reference-data source registry  (config/sources.yml)
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class ReferenceSource:
    name: str
    path: str
    comment: str = ""
    keys: tuple[str, ...] = ()
    not_null: tuple[str, ...] = ()


def parse_sources(doc: dict[str, Any]) -> list[ReferenceSource]:
    out = []
    for name, spec in (doc.get("reference_tables") or {}).items():
        out.append(
            ReferenceSource(
                name=name,
                path=spec["path"],
                comment=spec.get("comment", ""),
                keys=_as_tuple(spec.get("keys")),
                not_null=_as_tuple(spec.get("not_null")),
            )
        )
    return out


def sql_in_list(values: Iterable[str]) -> str:
    """Render a safe SQL IN-list of string literals."""
    vals = [str(v).replace("'", "''") for v in values]
    return "(" + ", ".join(f"'{v}'" for v in vals) + ")"

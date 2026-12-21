"""
DataSentry check library
========================
Turns the rules in a dataset YAML config into Spark column expressions.
Every check type is written ONCE here and reused by every rule and dataset.

Main entry points:
    load_config(path)                         read + validate a YAML config
    table_name(cfg, layer, table)             e.g. workspace.dq_silver.banking_customers
    validate_table(spark, cfg, df, table_cfg) cast, run all rules, tag PASS / FAIL
"""

from datetime import datetime

import yaml
from pyspark.sql import functions as F


# =============================================================================
# 1. Config: load, validate, name tables
# =============================================================================

KNOWN_CHECKS = {
    # check type   : keys it needs (besides name, check, dimension, action)
    "not_null":    ["column"],
    "regex":       ["column", "pattern"],
    "in_set":      ["column", "values"],
    "castable":    ["column"],
    "not_future":  ["column"],
    "range":       ["column"],
    "unique":      ["column"],
    "foreign_key": ["column", "ref_table", "ref_column"],
    "sql":         ["expression"],
}
NEEDS_TYPED_COLUMN = {"castable", "not_future", "range"}
VALID_ACTIONS = {"AUTO_FIX", "QUARANTINE", "ESCALATE"}
VALID_FIXES = {"deduplicate", "map_values"}
TOP_LEVEL = ["dataset", "version", "environment", "source", "scoring", "tables"]


def validate_config(cfg):
    """Return a list of problems. An empty list means the config is valid."""
    errors = []
    for key in TOP_LEVEL:
        if key not in cfg:
            errors.append(f"missing top-level key '{key}'")
    if errors:
        return errors

    dimensions = set(cfg["scoring"]["severity"])
    seen_tables = []
    for t in cfg["tables"]:
        tname = t.get("name", "?")
        for key in ["name", "file_pattern", "primary_key", "rules"]:
            if key not in t:
                errors.append(f"{tname}: missing '{key}'")
        typed = t.get("columns", {}) or {}
        names = set()
        for r in t.get("rules", []):
            rname = r.get("name", "?")
            where = f"{tname}.{rname}"
            if rname in names:
                errors.append(f"{where}: duplicate rule name")
            names.add(rname)
            check = r.get("check")
            if check not in KNOWN_CHECKS:
                errors.append(f"{where}: unknown check '{check}'")
                continue
            for key in KNOWN_CHECKS[check]:
                if key not in r:
                    errors.append(f"{where}: '{check}' needs '{key}'")
            if r.get("dimension") not in dimensions:
                errors.append(f"{where}: unknown dimension '{r.get('dimension')}'")
            if r.get("action") not in VALID_ACTIONS:
                errors.append(f"{where}: unknown action '{r.get('action')}'")
            if check in NEEDS_TYPED_COLUMN and r.get("column") not in typed:
                errors.append(f"{where}: column '{r.get('column')}' needs a typed entry under 'columns'")
            if check == "range" and not any(k in r for k in ["gt", "gte", "lt", "lte"]):
                errors.append(f"{where}: range needs one of gt, gte, lt, lte")
            if check == "foreign_key" and r.get("ref_table") not in seen_tables:
                errors.append(f"{where}: ref_table '{r.get('ref_table')}' must be listed before '{tname}'")
            fix = r.get("fix")
            if r.get("action") == "AUTO_FIX" and not fix:
                errors.append(f"{where}: AUTO_FIX rule needs a 'fix'")
            if fix and r.get("action") != "AUTO_FIX":
                errors.append(f"{where}: 'fix' is only allowed on AUTO_FIX rules")
            if fix and fix.get("type") not in VALID_FIXES:
                errors.append(f"{where}: unknown fix type '{fix.get('type')}'")
        seen_tables.append(tname)
    return errors


def load_config(path):
    """Read a YAML config and stop immediately if it is invalid."""
    with open(path) as f:
        cfg = yaml.safe_load(f)
    problems = validate_config(cfg)
    if problems:
        raise ValueError(f"Config {path} is invalid:\n  " + "\n  ".join(problems))
    return cfg


def table_name(cfg, layer, table):
    """Full Unity Catalog name, e.g. table_name(cfg, 'silver', 'customers')
    -> workspace.dq_silver.banking_customers"""
    env = cfg["environment"]
    return f"{env['catalog']}.{env['schemas'][layer]}.{cfg['dataset']}_{table}"


def get_table(cfg, name):
    """The config block for one table."""
    for t in cfg["tables"]:
        if t["name"] == name:
            return t
    raise KeyError(f"table '{name}' is not in the config")


# =============================================================================
# 2. Type casting: raw text stays untouched, a typed copy is added
# =============================================================================
# Uses try_* functions so a bad value becomes NULL instead of crashing the job.
# The castable rule then turns "text present but typed copy NULL" into a failure.

def _sql_str(s):
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _parse(func, col, formats):
    """coalesce(try_to_x(col, fmt1), try_to_x(col, fmt2), ...).
    A format of None means Spark's default parsing."""
    attempts = []
    for fmt in formats or [None]:
        if fmt is None:
            attempts.append(F.expr(f"{func}(`{col}`)"))
        else:
            attempts.append(F.expr(f"{func}(`{col}`, {_sql_str(fmt)})"))
    return attempts[0] if len(attempts) == 1 else F.coalesce(*attempts)


def cast_columns(df, columns_cfg):
    """Add one typed column per entry under 'columns' in the config."""
    for col, spec in (columns_cfg or {}).items():
        kind, target = spec["type"], spec["as"]
        if kind == "date":
            df = df.withColumn(target, _parse("try_to_date", col, spec.get("formats")))
        elif kind == "timestamp":
            df = df.withColumn(target, _parse("try_to_timestamp", col, spec.get("formats")))
        elif kind == "decimal":
            p, s = spec.get("precision", 18), spec.get("scale", 2)
            df = df.withColumn(target, F.expr(f"try_cast(`{col}` AS DECIMAL({p},{s}))"))
        else:
            raise ValueError(f"unsupported column type '{kind}' for '{col}'")
    return df


# =============================================================================
# 3. Checks that need data from other rows or tables (prepared before rules run)
# =============================================================================

def _helper_col(rule):
    return f"_dq_{rule['name']}"


def add_check_helpers(spark, cfg, df, table_cfg):
    """unique      -> count how often each value appears, joined back to every row
       foreign_key -> flag rows whose value exists in a PASS record of the parent table"""
    for r in table_cfg["rules"]:
        col, helper = r.get("column"), _helper_col(r)
        if r["check"] == "unique":
            counts = df.groupBy(col).agg(F.count("*").alias(helper))
            df = df.join(counts, on=[col], how="left")
        elif r["check"] == "foreign_key":
            parent = (spark.read.table(table_name(cfg, "silver", r["ref_table"]))
                      .filter(F.col("dq_status") == "PASS")
                      .select(F.col(r["ref_column"]).alias(col))
                      .distinct()
                      .withColumn(helper, F.lit(1)))
            df = df.join(parent, on=[col], how="left")
    return df


def helper_columns(table_cfg):
    return [_helper_col(r) for r in table_cfg["rules"] if r["check"] in ("unique", "foreign_key")]


# =============================================================================
# 4. One function per check type: rule config -> boolean Spark column
# =============================================================================
# Spark uses three-valued logic: a comparison with NULL gives NULL, and a NULL
# condition counts as FAIL. allow_null: true adds "OR value IS NULL" so an empty
# value passes this rule (its completeness rule catches it instead).

def _typed(table_cfg, rule):
    """(raw column, typed column, typed column's type) for a rule's column."""
    spec = table_cfg["columns"][rule["column"]]
    return F.col(rule["column"]), F.col(spec["as"]), spec["type"]


def _with_nulls(cond, value, rule):
    return value.isNull() | cond if rule.get("allow_null", False) else cond


def check_not_null(rule, table_cfg):
    return F.col(rule["column"]).isNotNull()


def check_regex(rule, table_cfg):
    value = F.col(rule["column"])
    return _with_nulls(value.rlike(rule["pattern"]), value, rule)


def check_in_set(rule, table_cfg):
    value = F.col(rule["column"])
    return _with_nulls(value.isin(list(rule["values"])), value, rule)


def check_castable(rule, table_cfg):
    raw, typed, _ = _typed(table_cfg, rule)
    return typed.isNotNull() | raw.isNull()


def check_not_future(rule, table_cfg):
    _, typed, kind = _typed(table_cfg, rule)
    now = F.current_date() if kind == "date" else F.current_timestamp()
    cond = typed < now if rule.get("strict", False) else typed <= now
    return _with_nulls(cond, typed, rule)


def check_range(rule, table_cfg):
    _, typed, _ = _typed(table_cfg, rule)
    parts = []
    if "gt" in rule:  parts.append(typed > F.lit(rule["gt"]))
    if "gte" in rule: parts.append(typed >= F.lit(rule["gte"]))
    if "lt" in rule:  parts.append(typed < F.lit(rule["lt"]))
    if "lte" in rule: parts.append(typed <= F.lit(rule["lte"]))
    cond = parts[0]
    for p in parts[1:]:
        cond = cond & p
    cond = _with_nulls(cond, typed, rule)
    if "when" in rule:
        # Only applies where the "when" condition holds; every other row passes.
        cond = ~F.expr(rule["when"]) | cond
    return cond


def check_unique(rule, table_cfg):
    return F.col(_helper_col(rule)) == 1


def check_foreign_key(rule, table_cfg):
    return F.col(_helper_col(rule)) == 1


def check_sql(rule, table_cfg):
    return F.expr(rule["expression"])


CHECKS = {
    "not_null":    check_not_null,
    "regex":       check_regex,
    "in_set":      check_in_set,
    "castable":    check_castable,
    "not_future":  check_not_future,
    "range":       check_range,
    "unique":      check_unique,
    "foreign_key": check_foreign_key,
    "sql":         check_sql,
}


def rule_condition(rule, table_cfg):
    """The boolean Spark column for one rule."""
    return CHECKS[rule["check"]](rule, table_cfg)


# =============================================================================
# 5. Apply all rules and tag every record
# =============================================================================

def apply_rules(df, rules, table_cfg, validated_at=None):
    """Adds rule_<name> (1 pass / 0 fail), dq_status (PASS only if every rule
    passes), failed_rules (comma-separated names) and validated_at."""
    rule_cols = []
    for r in rules:
        col = f"rule_{r['name']}"
        df = df.withColumn(col, F.when(rule_condition(r, table_cfg), F.lit(1)).otherwise(F.lit(0)))
        rule_cols.append((col, r["name"]))

    all_pass = F.lit(True)
    for col, _ in rule_cols:
        all_pass = all_pass & (F.col(col) == 1)

    df = df.withColumn("dq_status", F.when(all_pass, F.lit("PASS")).otherwise(F.lit("FAIL")))
    df = df.withColumn("failed_rules", F.concat_ws(", ", *[
        F.when(F.col(col) == 0, F.lit(name)) for col, name in rule_cols
    ]))
    df = df.withColumn("validated_at", F.lit(validated_at or datetime.now().isoformat()))
    return df


def validate_table(spark, cfg, df, table_cfg, validated_at=None):
    """Full Silver validation for one table: cast, prepare, apply rules, clean up."""
    df = cast_columns(df, table_cfg.get("columns"))
    df = add_check_helpers(spark, cfg, df, table_cfg)
    df = apply_rules(df, table_cfg["rules"], table_cfg, validated_at)
    return df.drop(*helper_columns(table_cfg))
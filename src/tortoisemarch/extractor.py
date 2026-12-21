"""Extract Tortoise ORM models into a ProjectState.

We walk the registered models and convert them into a diff-friendly
representation (ProjectState / ModelState / FieldState) that preserves
schema-critical details (primary_key, lengths/precision, etc) and
captures foreign-key metadata so we can generate correct FK SQL.
"""

import inspect
from typing import Any
from uuid import uuid4

from tortoise import Model, Tortoise, fields
from tortoise.fields.data import CharEnumFieldInstance, IntEnumFieldInstance

from tortoisemarch.constraints import normalize_exclusion_expressions
from tortoisemarch.database_defaults import extract_db_default
from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.extensions import PostgresExtension
from tortoisemarch.model_state import (
    ConstraintKind,
    ConstraintState,
    FieldState,
    IndexState,
    ManyToManyState,
    ModelState,
    ProjectState,
)
from tortoisemarch.schema_filtering import (
    FK_TYPES,
    INTEGER_RANK,
    is_schema_field_type,
    normalize_on_delete,
)

# ------------------------------- helpers --------------------------------

CANONICAL_FIELD_TYPES: list[tuple[str, type]] = [
    # Check subclasses first. SmallIntField and BigIntField inherit IntField.
    ("SmallIntField", fields.SmallIntField),
    ("BigIntField", fields.BigIntField),
    ("IntField", fields.IntField),
    # Booleans
    ("BooleanField", fields.BooleanField),
    # Character/text
    ("CharField", fields.CharField),
    ("TextField", fields.TextField),
    # Binary / bytes
    ("BinaryField", fields.BinaryField),
    # Numbers
    ("FloatField", fields.FloatField),
    ("DecimalField", fields.DecimalField),
    # UUID
    ("UUIDField", fields.UUIDField),
    # Date / time
    ("DatetimeField", fields.DatetimeField),
    ("DateField", fields.DateField),
    ("TimeField", fields.TimeField),
    ("TimedeltaField", fields.TimeDeltaField),
    # JSON
    ("JSONField", fields.JSONField),
    ("IntEnumField", IntEnumFieldInstance),
    ("CharEnumField", CharEnumFieldInstance),
]

RELATIONAL_SENTINELS = {
    "ForeignKeyFieldInstance",
    "OneToOneFieldInstance",
    "ManyToManyFieldInstance",
    "BackwardFKRelation",
}
EXCLUSION_EXPRESSION_PARTS = 2


def _safe_default(value: Any) -> Any:
    """Normalize field defaults for migration state.

    Callable defaults (e.g. `uuid.uuid4`, `list`, `datetime.now`)
    are replaced with the string 'python_callable' because function objects
    are not stable across runs and cannot be meaningfully serialized.
    This avoids unreadable migration files and broken diffs.
    """
    return "python_callable" if callable(value) else value


def _field_type_name(field: Any) -> str:
    """Return a stable field type name (e.g. 'UUIDField', 'CharField').

    It is more difficult than simply returning field.__class__.__name__
    as it is perfectly possible for the user to have subclassed native
    Tortoise fields.
    """
    raw_name = field.__class__.__name__

    if raw_name in RELATIONAL_SENTINELS:
        return raw_name

    for canonical_name, field_type in CANONICAL_FIELD_TYPES:
        if isinstance(field, field_type):
            return canonical_name

    return raw_name  # custom/unsupported-type fallback


def _resolve_related_bits(
    field: Any,
) -> tuple[str | None, str | None, str, str | None]:
    """Return (related_table, related_model_label, to_field, on_delete) for FK.

    - related_table: DB table name of the target model, if resolvable
    - related_model_label: 'pkg.module.ModelName' or raw string if unresolved
    - to_field: target field name (defaults to 'id')
    - on_delete: normalized SQL action or None
    """
    related_table: str | None = None
    related_model_label: str | None = None
    to_field = getattr(field, "to_field", "id")
    on_delete = normalize_on_delete(getattr(field, "on_delete", None))

    related_model = getattr(field, "related_model", None)
    if related_model is None:
        return related_table, related_model_label, to_field, on_delete

    # Case 1: it's a class, maybe a Tortoise Model subclass
    if inspect.isclass(related_model):
        try:
            is_model = issubclass(related_model, Model)
        except TypeError:
            is_model = False

        if is_model:
            # Table name
            meta = getattr(related_model, "_meta", None)
            table = getattr(meta, "db_table", None)
            if table is None:
                name = getattr(related_model, "__name__", None)
                table = name.lower() if isinstance(name, str) else None
            related_table = table

            # Qualified label
            module = getattr(related_model, "__module__", None)
            name = getattr(related_model, "__name__", None)
            if isinstance(module, str) and isinstance(name, str):
                related_model_label = f"{module}.{name}"
            else:
                related_model_label = str(related_model)
        else:
            # Not a Model subclass (proxy, sentinel, etc.)
            related_model_label = str(related_model)

    else:
        # Likely a lazy string like "app.Model"
        related_model_label = str(related_model)

    return related_table, related_model_label, to_field, on_delete


def _infer_referenced_type(field: Any) -> str | None:
    """Return the referenced PK abstract type name for FK targets.

    Allowed types: SmallIntField, IntField, BigIntField, UUIDField
        and CharField.

    Returns:
        The abstract type of the referenced PK (string) or None if not resolvable.

    Raises:
        InvalidMigrationError: If the referenced PK type is unsupported for FKs.

    """
    related_model = getattr(field, "related_model", None)
    to_field = getattr(field, "to_field", "id")

    if not (
        related_model
        and isinstance(related_model, type)
        and issubclass(related_model, Model)
    ):
        return None

    pk_field = related_model._meta.fields_map.get(to_field)  # noqa: SLF001
    if pk_field is None:
        return None

    reference_fields = (
        ("SmallIntField", fields.SmallIntField),
        ("BigIntField", fields.BigIntField),
        ("IntField", fields.IntField),
        ("UUIDField", fields.UUIDField),
        ("CharField", fields.CharField),
    )
    for name, ref_field in reference_fields:
        if isinstance(pk_field, ref_field):
            return name

    # Fallback: keep the informative error message with the real class name
    tname = _field_type_name(pk_field)
    model_label = f"{related_model.__module__}.{related_model.__name__}"
    msg = (
        f"Unsupported FK target type '{tname}' on {model_label}.{to_field}. "
        "Only integer, UUID and character fields can be referenced."
    )
    raise InvalidMigrationError(msg)


# ------------------------------ extractors ------------------------------


def _extract_relation_options(field: Any, field_type: str) -> dict[str, Any]:
    """Resolve logical relation metadata and the physical columns used in SQL."""
    related_table, related_model_label, to_field, on_delete = _resolve_related_bits(
        field,
    )
    ref_type = _infer_referenced_type(field)  # may be None if unresolved

    opts: dict[str, Any] = {
        "related_table": related_table,  # preferred for SQL rendering
        "related_model": related_model_label,  # informational/debug
        "to_field": to_field,
        "on_delete": on_delete,
        "referenced_type": ref_type,  # 'IntField'/'UUIDField'/... or None
    }
    opts["db_constraint"] = field.db_constraint
    related_field = getattr(field, "to_field_instance", None)
    if related_field is not None:
        target_column = related_field.source_field or to_field
        if target_column != to_field:
            opts["referenced_column"] = target_column
        if ref_type == "CharField":
            opts["max_length"] = related_field.max_length
    model = getattr(field, "model", None)
    if model is not None:
        backing = model._meta.fields_map.get(field.source_field)  # noqa: SLF001
        if backing is not None:
            opts["db_column"] = backing.source_field or field.source_field
    if field_type == "OneToOneFieldInstance":
        # We always persist one-to-one as unique so generated SQL and diffs
        # remain stable even if upstream field metadata changes.
        opts["unique"] = True

    return opts


def extract_field_state(name: str, field: Any) -> FieldState:
    """Convert a Tortoise field instance into a FieldState with rich options."""
    field_type = _field_type_name(field)

    # Base options common to most fields
    opts: dict[str, Any] = {
        "null": bool(getattr(field, "nullable", getattr(field, "null", False))),
        "default": _safe_default(getattr(field, "default", None)),
        "db_default": extract_db_default(field),
        "auto_now": bool(getattr(field, "auto_now", False)),
        "auto_now_add": bool(getattr(field, "auto_now_add", False)),
        "unique": bool(getattr(field, "unique", False)),
        "index": bool(getattr(field, "index", False)),
        "primary_key": bool(getattr(field, "pk", getattr(field, "primary_key", False))),
    }

    python_default = getattr(field, "default", None)
    for factory, label in ((list, "list"), (dict, "dict"), (uuid4, "uuid4")):
        if python_default is factory:
            opts["default_callable"] = label
            break

    if opts["primary_key"] and field_type in INTEGER_RANK:
        opts["generated"] = bool(field.generated)
    elif getattr(field, "generated", False):
        msg = f"Unsupported database-generated field {name!r} ({field_type})."
        raise InvalidMigrationError(msg)

    if opts.get("generated") and opts["db_default"] != {"kind": "none"}:
        msg = (
            f"Database-generated integer primary key {name!r} "
            "cannot also declare db_default."
        )
        raise InvalidMigrationError(msg)

    # Column override (Tortoise uses `source_field` for the DB column name)
    if getattr(field, "source_field", None):
        opts["db_column"] = field.source_field or None

    # String / numeric precision
    for attribute in ("max_length", "max_digits", "decimal_places"):
        if hasattr(field, attribute):
            opts[attribute] = getattr(field, attribute)

    # Relational fields: capture FK and One-to-One metadata
    # We skip M2M which is handled via through tables.
    if field_type in FK_TYPES:
        opts.update(_extract_relation_options(field, field_type))

    return FieldState(name=name, field_type=field_type, **opts)


def _normalize_columns(columns: Any) -> tuple[str, ...]:
    """Normalize a field/column sequence into lowercase tuple form."""
    if columns is None:
        return ()
    if isinstance(columns, str):
        return (columns.lower(),)
    return tuple(str(column).lower() for column in columns)


def _index_state_from_meta_entry(entry: Any) -> IndexState:
    """Convert a Meta.indexes entry into IndexState."""
    if isinstance(entry, (tuple, list)):
        columns = _normalize_columns(entry)
        if not columns:
            msg = "Meta.indexes cannot contain empty column definitions."
            raise InvalidMigrationError(msg)
        return IndexState(columns=columns)

    columns = _normalize_columns(getattr(entry, "fields", None))
    if not columns:
        msg = (
            "Only field-based indexes are currently supported. "
            f"Could not extract columns from {entry!r}."
        )
        raise InvalidMigrationError(msg)
    return IndexState(
        columns=columns,
        name=getattr(entry, "name", None),
        unique=bool(getattr(entry, "unique", False)),
        index_type=str(
            getattr(entry, "INDEX_TYPE", getattr(entry, "index_type", "")) or "",
        ),
        extra=str(getattr(entry, "extra", "") or ""),
    )


def _constraint_entry_data(entry: Any) -> tuple[str, dict[str, Any]]:
    """Return a normalized constraint class name and payload dict."""
    payload: dict[str, Any] = {}
    class_name = entry.__class__.__name__

    if hasattr(entry, "describe") and callable(entry.describe):
        described = entry.describe()
        if isinstance(described, dict):
            payload.update(described)
            class_name = str(described.get("type") or class_name)

    if hasattr(entry, "deconstruct") and callable(entry.deconstruct):
        path, args, kwargs = entry.deconstruct()
        class_name = path.rsplit(".", 1)[-1]
        payload.update(kwargs)
        if args and "check" not in payload and "condition" not in payload:
            payload["args"] = args

    for key in (
        "fields",
        "name",
        "condition",
        "check",
        "expressions",
        "index_type",
    ):
        if key not in payload and hasattr(entry, key):
            payload[key] = getattr(entry, key)

    return class_name, payload


def _coerce_check_expression(entry: Any, payload: dict[str, Any]) -> str:
    """Extract a stable SQL-ish check expression from a constraint object."""
    candidate = payload.get("check")
    if candidate is None:
        candidate = payload.get("condition")
    if candidate is None and payload.get("args"):
        candidate = payload["args"][0]
    if isinstance(candidate, str) and candidate.strip():
        return candidate.strip()
    msg = (
        "CheckConstraint payloads must expose a string `check`/`condition` "
        f"expression. Could not extract one from {entry!r}."
    )
    raise InvalidMigrationError(msg)


def _coerce_exclusion_expressions(
    entry: Any,
    payload: dict[str, Any],
) -> tuple:
    """Extract normalized typed exclusion-expression pairs."""
    raw_expressions = payload.get("expressions")
    if raw_expressions is None:
        raw_expressions = payload.get("fields")

    try:
        return normalize_exclusion_expressions(
            raw_expressions,
            error_context=f"ExclusionConstraint {entry!r}",
        )
    except ValueError as error:
        msg = str(error)
        raise InvalidMigrationError(msg) from error


def _constraint_state_from_meta_entry(entry: Any) -> ConstraintState:
    """Convert a Meta.constraints entry into ConstraintState."""
    class_name, payload = _constraint_entry_data(entry)
    name = payload.get("name")
    if "UniqueConstraint" in class_name:
        condition = payload.get("condition")
        if condition:
            msg = (
                "Conditional unique constraints are not supported by the current "
                f"TortoiseMarch contract: {entry!r}"
            )
            raise InvalidMigrationError(msg)
        columns = _normalize_columns(payload.get("fields"))
        if not columns:
            msg = f"UniqueConstraint must define fields: {entry!r}"
            raise InvalidMigrationError(msg)
        return ConstraintState(kind=ConstraintKind.UNIQUE, name=name, columns=columns)

    if "CheckConstraint" in class_name:
        return ConstraintState(
            kind=ConstraintKind.CHECK,
            name=name,
            check=_coerce_check_expression(entry, payload),
        )

    if "ExclusionConstraint" in class_name:
        index_type = str(payload.get("index_type", "") or "").strip().lower()
        if not index_type:
            msg = f"ExclusionConstraint must define index_type: {entry!r}"
            raise InvalidMigrationError(msg)
        condition = payload.get("condition")
        if condition is not None:
            condition = str(condition).strip() or None
        return ConstraintState(
            kind=ConstraintKind.EXCLUDE,
            name=name,
            expressions=_coerce_exclusion_expressions(entry, payload),
            index_type=index_type,
            condition=condition,
        )

    msg = f"Unsupported model constraint type: {class_name}"
    raise InvalidMigrationError(msg)


def _extract_model_indexes(meta: Any, meta_config: Any) -> list[IndexState]:
    """Extract model-level indexes from runtime/meta configuration."""
    raw_indexes = (
        getattr(meta, "indexes", None) or getattr(meta_config, "indexes", None) or ()
    )
    indexes: list[IndexState] = []
    for entry in raw_indexes:
        index = _index_state_from_meta_entry(entry)
        if index not in indexes:
            indexes.append(index)
    return indexes


def _extract_model_constraints(meta: Any, meta_config: Any) -> list[ConstraintState]:
    """Extract model-level constraints and normalize legacy unique_together."""
    constraints: list[ConstraintState] = []

    raw_constraints = list(getattr(meta, "constraints", None) or ())
    if not raw_constraints:
        raw_constraints = list(getattr(meta_config, "constraints", None) or ())
    # We keep TortoiseMarch-only constraints in a namespaced Meta attribute so
    # projects can use Postgres features that Tortoise ORM does not expose yet.
    raw_constraints.extend(
        list(getattr(meta_config, "tortoisemarch_constraints", None) or ()),
    )

    for entry in raw_constraints:
        constraint = _constraint_state_from_meta_entry(entry)
        if constraint not in constraints:
            constraints.append(constraint)

    raw_unique_together = (
        getattr(meta, "unique_together", None)
        or getattr(meta_config, "unique_together", None)
        or ()
    )
    for entry in raw_unique_together:
        columns = _normalize_columns(entry)
        if not columns:
            continue
        constraint = ConstraintState(kind=ConstraintKind.UNIQUE, columns=columns)
        if constraint not in constraints:
            constraints.append(constraint)

    return constraints


def _extract_extension_from_meta_entry(entry: Any) -> PostgresExtension:
    """Convert one model-level extension declaration into PostgresExtension."""
    if isinstance(entry, PostgresExtension):
        return entry

    if isinstance(entry, str):
        msg = (
            "Meta.tortoisemarch_extensions must contain PostgresExtension objects, "
            f"not bare strings like {entry!r}."
        )
        raise InvalidMigrationError(msg)

    if hasattr(entry, "describe") and callable(entry.describe):
        described = entry.describe()
        if isinstance(described, dict) and "PostgresExtension" in str(
            described.get("type", ""),
        ):
            return PostgresExtension.from_dict(described)

    if hasattr(entry, "deconstruct") and callable(entry.deconstruct):
        path, _args, kwargs = entry.deconstruct()
        if path.rsplit(".", 1)[-1] == "PostgresExtension":
            return PostgresExtension.from_dict(kwargs)

    msg = f"Unsupported TortoiseMarch extension declaration: {entry!r}"
    raise InvalidMigrationError(msg)


def _extract_model_extensions(meta: Any, meta_config: Any) -> list[PostgresExtension]:
    """Extract TortoiseMarch-owned extension declarations from one model."""
    raw_extensions = list(getattr(meta, "tortoisemarch_extensions", None) or ())
    raw_extensions.extend(
        list(getattr(meta_config, "tortoisemarch_extensions", None) or ()),
    )

    deduped: dict[str, PostgresExtension] = {}
    for entry in raw_extensions:
        extension = _extract_extension_from_meta_entry(entry)
        deduped[extension.name] = extension
    return [deduped[name] for name in sorted(deduped)]


def extract_model_state(model_cls: type[Model]) -> ModelState:
    """Convert a Tortoise model class into a ModelState.

    Preserves field order as defined by Tortoise (fields_map is ordered).

    Skips:
        - ManyToMany pseudo-fields (handled via through tables)
        - reverse relations (e.g. BackwardFKRelation)
        - scalar backing fields for FKs (e.g. `author_id` when we already
          have a forward ForeignKeyFieldInstance describing that column)
    """
    field_states: dict[str, FieldState] = {}
    meta = model_cls._meta  # noqa: SLF001

    # Tortoise rewrites a relation's source_field to the *attribute* of
    # its scalar backing field. That field holds the actual column override.
    # Keep one logical field so an FK cannot create a duplicate SQL column.
    backing_fields = {
        field.source_field or f"{name}_id"
        for name, field in meta.fields_map.items()
        if _field_type_name(field) in FK_TYPES
    }
    for fname, field in meta.fields_map.items():
        if fname in backing_fields or not is_schema_field_type(_field_type_name(field)):
            continue
        field_states[fname.lower()] = extract_field_state(fname, field)

    meta_config = getattr(model_cls, "Meta", None)

    return ModelState(
        name=model_cls.__name__,
        db_table=getattr(meta, "db_table", model_cls.__name__.lower()),
        field_states=field_states,
        indexes=_extract_model_indexes(meta, meta_config),
        constraints=_extract_model_constraints(meta, meta_config),
    )


def _association_target(model: type[Model]) -> dict[str, Any]:
    """Resolve the actual PK column and SQL type of a join-table endpoint."""
    meta = model._meta  # noqa: SLF001
    pk = meta.pk
    field_type = _field_type_name(pk)
    if field_type not in {
        "SmallIntField",
        "IntField",
        "BigIntField",
        "UUIDField",
        "CharField",
    }:
        msg = f"Unsupported many-to-many target type {field_type} on {model.__name__}."
        raise InvalidMigrationError(msg)
    target = {"referenced_type": field_type, "to_field": meta.pk_attr}
    if pk.source_field and pk.source_field != meta.pk_attr:
        target["referenced_column"] = pk.source_field
    if field_type == "CharField":
        target["max_length"] = pk.max_length
    return target


def _extract_many_to_many(
    apps,
    registered_tables: set[str],
) -> dict[str, ManyToManyState]:
    """Track forward relationships, including those using registered through models."""
    relationships = {}
    managed_tables = set()
    for models in apps.values():
        for model in models.values():
            meta = model._meta  # noqa: SLF001
            for name in sorted(meta.m2m_fields):
                relation = meta.fields_map[name]
                if relation._generated:  # noqa: SLF001
                    continue
                if (
                    not relation.through
                    or not relation.backward_key
                    or not relation.related_model
                ):
                    msg = (
                        f"Unresolved many-to-many relation {model.__name__}.{name}. "
                        "Initialise Tortoise first."
                    )
                    raise InvalidMigrationError(msg)
                managed = relation.through not in registered_tables
                if managed and relation.through in managed_tables:
                    msg = (
                        "Multiple declarations of implicit through table "
                        f"{relation.through!r}; use a registered through model."
                    )
                    raise InvalidMigrationError(msg)
                if managed:
                    managed_tables.add(relation.through)
                if relation.forward_key == relation.backward_key:
                    msg = (
                        f"Many-to-many relation {model.__name__}.{name} "
                        "requires distinct through keys."
                    )
                    raise InvalidMigrationError(msg)
                if (
                    relation.through_schema
                    or relation.through != relation.through.lower()
                ):
                    msg = (
                        "Unsupported schema-qualified or mixed-case implicit "
                        f"through table {relation.through!r}."
                    )
                    raise InvalidMigrationError(msg)
                state = ManyToManyState(
                    owner_table=meta.db_table,
                    name=name,
                    related_table=relation.related_model._meta.db_table,  # noqa: SLF001
                    through=relation.through,
                    backward_key=relation.backward_key,
                    forward_key=relation.forward_key,
                    backward_field=_association_target(model),
                    forward_field=_association_target(relation.related_model),
                    related_name=relation.related_name,
                    unique=relation.unique,
                    db_constraint=relation.db_constraint,
                    on_delete=normalize_on_delete(relation.on_delete) or "CASCADE",
                    managed=managed,
                )
                relationships[state.key] = state
    return relationships


def extract_project_state(
    *,
    apps: dict[str, dict[str, type[Model]]] | None = None,
) -> ProjectState:
    """Extract models from Tortoise into a ProjectState."""
    apps = apps or Tortoise.apps or {}
    # Count class names so we can disambiguate duplicates by app label and
    # avoid silently dropping models that share the same class name.
    name_counts: dict[str, int] = {}
    for models in apps.values():
        for model_cls in models.values():
            name = model_cls.__name__
            name_counts[name] = name_counts.get(name, 0) + 1

    model_states: dict[str, ModelState] = {}
    extensions: dict[str, PostgresExtension] = {}
    for app_label, models in apps.items():
        for model_cls in models.values():
            ms = extract_model_state(model_cls)
            name = model_cls.__name__
            key = name if name_counts.get(name, 0) == 1 else f"{app_label}.{name}"
            ms.name = key
            model_states[key] = ms
            meta = model_cls._meta  # noqa: SLF001
            meta_config = getattr(model_cls, "Meta", None)
            for extension in _extract_model_extensions(meta, meta_config):
                extensions[extension.name] = extension
    return ProjectState(
        model_states=model_states,
        many_to_many=_extract_many_to_many(
            apps,
            {ms.db_table for ms in model_states.values()},
        ),
        extensions=[extensions[name] for name in sorted(extensions)],
    )

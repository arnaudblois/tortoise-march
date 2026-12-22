"""Diff two ProjectState objects and produce schema operations.

State A (from_state): result of applying existing migrations.
State B (to_state):   current models in code.

This differ compares model/field presence and field attributes
(including primary_key, lengths/precision, FK metadata, etc.) and emits
operations to move from A -> B.

The CLI asks about possible field renames and passes confirmed pairs in
`rename_map`. Model renames are inferred separately from table and field
similarity. A plain column rename uses RenameField. AlterField also carries
the metadata needed to update derived indexes and constraints.
"""

from collections import defaultdict
from collections.abc import Iterator
from dataclasses import dataclass
from difflib import SequenceMatcher
from enum import Enum
from typing import Any

from tortoisemarch.constraints import FieldRef, RawSQL
from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.extensions import PostgresExtension
from tortoisemarch.model_state import (
    ConstraintKind,
    ConstraintState,
    FieldState,
    IndexState,
    ModelState,
    ProjectState,
)
from tortoisemarch.operations import (
    AddConstraint,
    AddExtension,
    AddField,
    AlterField,
    AlterManyToMany,
    CreateIndex,
    CreateManyToMany,
    CreateModel,
    Operation,
    RemoveConstraint,
    RemoveExtension,
    RemoveField,
    RemoveIndex,
    RemoveManyToMany,
    RemoveModel,
    RenameConstraint,
    RenameField,
    RenameModel,
    constraint_db_name,
    creation_options,
    default_index_name,
    physical_fk_constraint_name,
)
from tortoisemarch.schema_filtering import (
    FK_TYPES,
    is_schema_field_type,
    supports_type_change,
)

# ----------------------------- helpers ---------------------------------


@dataclass(frozen=True, slots=True)
class FKDependencyEdge:
    """Represent one FK dependency edge used in cycle diagnostics."""

    src_model: str
    src_table: str
    src_field: str
    dst_model: str
    dst_table: str
    field_type: str


def _options_with_type(fs: FieldState) -> dict[str, Any]:
    """Return field options plus its abstract type under the key 'type'."""
    opts = dict(fs.options)
    if isinstance(opts.get("default"), Enum):
        opts["default"] = opts["default"].value
    opts.setdefault("type", fs.field_type)
    return opts


def _options_for_alter(fs: FieldState) -> dict[str, Any]:
    """Return a complete, stable option set for AlterField diffing and rendering.

    Ensures the abstract field type is always present, and rehydrates
    essential implicit defaults (e.g. CharField max_length) so that
    ALTER statements can be generated deterministically.
    """
    opts = _options_with_type(fs)

    if opts.get("primary_key"):
        # Strip redundant flags for PKs (unique/index implied, null always False)
        for k in ("unique", "index", "null"):
            opts.pop(k, None)

    # For relational fields, fill in implicit defaults so missing keys
    # don't produce spurious alters when comparing to explicit options.
    if fs.field_type in FK_TYPES:
        # Default DB column name follows Tortoise conventions.
        opts["db_column"] = opts.get("db_column") or f"{fs.name}_id"
        opts["to_field"] = opts.get("to_field") or "id"
        # Tortoise defaults to CASCADE if not provided.
        opts["on_delete"] = opts.get("on_delete") or "CASCADE"
        # referenced_type may be None if unresolved; keep it stable.
        opts.setdefault("referenced_type", None)
        if fs.field_type == "OneToOneFieldInstance":
            # One-to-one implies uniqueness even if not explicitly set.
            opts["unique"] = True

    # if max_length was compacted away, rehydrate the default so comparisons
    # and SQL rendering remain deterministic
    if fs.field_type == "CharField":
        ml = opts.get("max_length")
        if ml is None:
            opts["max_length"] = 255

    return opts


def _options_for_change(old_fs: FieldState, new_fs: FieldState) -> tuple[dict, dict]:
    """Normalize legacy defaults consistently for alterations and renames."""
    old_opts = _options_for_alter(old_fs)
    new_opts = _options_for_alter(new_fs)

    if old_fs.field_type in FK_TYPES and new_fs.field_type in FK_TYPES:
        # Naming is a fact of the applied history, not a model option. Only a
        # rebuilt FK starts using the new naming convention.
        rebuild = any(
            old_opts[key] != new_opts[key]
            for key in ("db_constraint", "db_column", "on_delete")
        )
        new_opts["named_fk"] = new_fs.db_constraint if rebuild else old_fs.named_fk

    # Histories predating db_default retain their existing SQL defaults
    # when the model still declares the same Python default. Explicit DB
    # defaults (or a deliberate default change) opt into the new format.
    if (
        old_opts.get("db_default") is None
        and new_opts.get("db_default") == {"kind": "none"}
        and old_opts.get("default") == new_opts.get("default")
    ):
        comparable_new = {**new_opts, "db_default": None}
        # Adopt explicit metadata on a changed legacy field when there was
        # no persistent default to preserve. Otherwise retain legacy SQL.
        if old_opts == comparable_new or old_opts.get("default") not in (
            None,
            "python_callable",
        ):
            new_opts["db_default"] = None

    return old_opts, new_opts


def _same_except_name(old_fs, new_fs) -> bool:
    """Check if two FieldStates are identical aside from the name."""
    return (old_fs.field_type == new_fs.field_type) and (
        old_fs.options == new_fs.options
    )


def _base_name(n: str) -> str:
    """Normalize a column/field name for similarity comparison."""
    n = n.lower()
    n = n.removesuffix("_id")
    return "".join(ch if ch.isalnum() else " " for ch in n).strip()


def _name_similarity(a: str, b: str) -> float:
    """Return a name similarity ratio in [0, 1]."""
    return SequenceMatcher(None, _base_name(a), _base_name(b)).ratio()


def _table_similarity(a: str, b: str) -> float:
    """Return a similarity score for DB table names in [0, 1]."""
    return _name_similarity(a, b)


def _schema_fields(ms: ModelState) -> dict[str, FieldState]:
    """Return schema-relevant FieldStates for a model."""
    return {
        k: v for k, v in ms.field_states.items() if is_schema_field_type(v.field_type)
    }


def _pk_field(ms: ModelState) -> FieldState | None:
    """Return the primary key FieldState for a model, if present."""
    for fs in _schema_fields(ms).values():
        if fs.primary_key:
            return fs
    return None


def _model_rename_score(old_ms: ModelState, new_ms: ModelState) -> float:
    """Compute a similarity score indicating if two models are likely the same."""
    old_fields = _schema_fields(old_ms)
    new_fields = _schema_fields(new_ms)

    if not old_fields or not new_fields:
        return 0.0

    # Strict matching on (normalized field key + type) for now.
    matches = 0
    for k, old_fs in old_fields.items():
        new_fs = new_fields.get(k)
        if new_fs and new_fs.field_type == old_fs.field_type:
            matches += 1

    overlap = matches / max(len(old_fields), len(new_fields))

    score = overlap

    # Strong signal: same PK type
    old_pk = _pk_field(old_ms)
    new_pk = _pk_field(new_ms)
    if old_pk and new_pk and old_pk.field_type == new_pk.field_type:
        score += 0.2

    # Mild signal: same number of schema fields
    if len(old_fields) == len(new_fields):
        score += 0.1

    # Table-name similarity helps catch renames even if some fields diverged.
    score += 0.2 * _table_similarity(old_ms.db_table, new_ms.db_table)

    # Cap at 1.0
    return min(score, 1.0)


def _implicit_field_indexes(ms: ModelState) -> set[tuple[Any, ...]]:
    """Return indexes implicitly created by field-level index flags."""
    implicit: set[tuple[Any, ...]] = set()
    for fs in ms.field_states.values():
        if fs.index and not fs.unique and not fs.primary_key:
            cols = _physical_index_columns(ms, (fs.name,))
            implicit.add(IndexState(columns=cols).semantic_key)
    return implicit


def _normalize_index_state(ms: ModelState, index: IndexState) -> IndexState:
    """Return an IndexState using physical DB column names."""
    return IndexState(
        columns=_physical_index_columns(ms, tuple(index.columns)),
        name=index.name,
        unique=index.unique,
        index_type=index.index_type,
        extra=index.extra,
    )


def _model_indexes(ms: ModelState) -> list[IndexState]:
    """Return canonical model-level indexes excluding implicit field indexes."""
    implicit = _implicit_field_indexes(ms)
    indexes = [_normalize_index_state(ms, index) for index in ms.indexes]
    return [index for index in indexes if index.semantic_key not in implicit]


def _normalize_constraint_state(
    ms: ModelState,
    constraint: ConstraintState,
) -> ConstraintState:
    """Return a ConstraintState using physical DB column names where needed."""
    if constraint.kind == ConstraintKind.UNIQUE:
        return ConstraintState(
            kind=ConstraintKind.UNIQUE,
            name=constraint.name,
            columns=_physical_index_columns(ms, tuple(constraint.columns)),
        )
    if constraint.kind == ConstraintKind.EXCLUDE:
        expressions: list[tuple[FieldRef | RawSQL, str]] = []
        for expression, operator in constraint.expressions:
            if isinstance(expression, FieldRef):
                physical_column = _physical_index_columns(ms, (expression.name,))[0]
                expressions.append((FieldRef(physical_column), operator))
            else:
                expressions.append((expression, operator))
        return ConstraintState(
            kind=ConstraintKind.EXCLUDE,
            name=constraint.name,
            expressions=tuple(expressions),
            index_type=constraint.index_type,
            condition=constraint.condition,
        )
    return constraint


def _model_constraints(ms: ModelState) -> list[ConstraintState]:
    """Return canonical model-level constraints."""
    return [
        _normalize_constraint_state(ms, constraint) for constraint in ms.constraints
    ]


def _physical_index_columns(ms: ModelState, cols: tuple[str, ...]) -> tuple[str, ...]:
    """Map logical field names to physical DB column names for indexes."""
    physical: list[str] = []
    for col in cols:
        fs = ms.field_states.get(col.lower())
        if fs is None and col.lower().endswith("_id"):
            candidate = ms.field_states.get(col.lower().removesuffix("_id"))
            if candidate is not None and candidate.field_type in FK_TYPES:
                fs = candidate
        if fs:
            if fs.db_column:
                physical.append(fs.db_column)
                continue
            if fs.field_type in FK_TYPES:
                physical.append(f"{fs.name}_id")
                continue
            physical.append(fs.name)
        else:
            physical.append(col)
    return tuple(physical)


def _constraint_field_names(constraint: ConstraintState) -> set[str]:
    """Return logical field names referenced by one constraint payload."""
    if constraint.kind == ConstraintKind.UNIQUE:
        return {column.lower() for column in constraint.columns}

    if constraint.kind == ConstraintKind.EXCLUDE:
        return {
            expression.name.lower()
            for expression, _operator in constraint.expressions
            if isinstance(expression, FieldRef)
        }

    return set()


def _constraint_column_hints(
    model_state: ModelState,
    constraint: ConstraintState,
) -> tuple[dict[str, str], tuple[str, ...]]:
    """Return the minimal metadata needed to render one constraint correctly.

    We keep custom physical-column overrides explicit, but we rely on the
    standard `<field>_id` convention for relational fields so generated
    migrations do not repeat that mapping noisily.
    """
    field_names = _constraint_field_names(constraint)
    if not field_names:
        return {}, ()

    custom_column_map: dict[str, str] = {}
    fk_fields: list[str] = []
    fields = _schema_fields(model_state)
    for field_name in sorted(field_names):
        field_state = fields.get(field_name)
        if field_state is None:
            physical_name = _physical_index_columns(model_state, (field_name,))[0]
            if physical_name != field_name:
                custom_column_map[field_name] = physical_name
            continue
        physical_name = _physical_index_columns(model_state, (field_state.name,))[0]
        default_physical_name = (
            f"{field_state.name}_id"
            if field_state.field_type in FK_TYPES
            else field_state.name
        )
        if physical_name != default_physical_name:
            custom_column_map[field_name] = physical_name
            continue
        if field_state.field_type in FK_TYPES:
            fk_fields.append(field_name)

    return custom_column_map, tuple(fk_fields)


def _project_extensions(state: ProjectState) -> dict[str, PostgresExtension]:
    """Return project extensions keyed by normalized name."""
    return {extension.name: extension for extension in state.extensions}


def _rename_pairs_for_model_indexes(
    old_model: ModelState,
    *,
    new_db_table: str,
) -> list[tuple[str, str]]:
    """Return default-name index renames needed after a table rename.

    Postgres keeps existing index names when a table is renamed. We rename only
    default-derived names here so later operations can keep deriving the same
    physical names from the new table name without drifting.
    """
    renames: set[tuple[str, str]] = set()

    for index in _model_indexes(old_model):
        old_name = default_index_name(
            old_model.db_table,
            index.columns,
            unique=index.unique,
        )
        # CreateIndex writes the derived name into history, even when the
        # model declared no name. Preserve genuinely custom names.
        if index.name not in (None, old_name):
            continue
        new_name = default_index_name(
            new_db_table,
            index.columns,
            unique=index.unique,
        )
        if old_name != new_name:
            renames.add((old_name, new_name))

    for field_state in _schema_fields(old_model).values():
        if not field_state.index or field_state.unique or field_state.primary_key:
            continue
        columns = _physical_index_columns(old_model, (field_state.name,))
        old_name = default_index_name(old_model.db_table, columns, unique=False)
        new_name = default_index_name(new_db_table, columns, unique=False)
        if old_name != new_name:
            renames.add((old_name, new_name))

    return sorted(renames)


def _rename_pairs_for_field_constraints(
    old_model: ModelState,
    *,
    new_db_table: str,
) -> list[tuple[str, str]]:
    """Rename derived foreign key and unique constraints with the table.

    Field-level unique flags are not tracked in `ModelState.constraints`, so we
    handle them alongside the model rename itself.
    """
    renames: set[tuple[str, str]] = set()

    for field_state in _schema_fields(old_model).values():
        if (
            field_state.field_type in FK_TYPES
            and field_state.db_constraint
            and field_state.named_fk
        ):
            column = _physical_index_columns(old_model, (field_state.name,))[0]
            old_fk_name = physical_fk_constraint_name(old_model.db_table, column)
            new_fk_name = physical_fk_constraint_name(new_db_table, column)
            if old_fk_name != new_fk_name:
                renames.add((old_fk_name, new_fk_name))
        is_unique = (
            bool(field_state.unique)
            or field_state.field_type == "OneToOneFieldInstance"
        )
        if not is_unique or field_state.primary_key:
            continue

        columns = _physical_index_columns(old_model, (field_state.name,))
        constraint = ConstraintState(kind=ConstraintKind.UNIQUE, columns=columns)
        old_name = constraint_db_name(old_model.db_table, constraint)
        new_name = constraint_db_name(new_db_table, constraint)
        if old_name != new_name:
            renames.add((old_name, new_name))

    return sorted(renames)


def _detect_model_renames(
    removed: dict[str, ModelState],
    added: dict[str, ModelState],
    *,
    threshold: float = 0.90,
) -> list[tuple[str, str]]:
    """Pair identical tables first, then accept mutually best structural matches."""
    # A renamed class can keep its table even if its field list also changed.
    # Reserve these pairs before scoring, so a similar model cannot claim one.
    old_tables = {model.db_table: name for name, model in removed.items()}
    new_tables = {model.db_table: name for name, model in added.items()}
    shared = old_tables.keys() & new_tables.keys()
    pairs = [(old_tables[table], new_tables[table]) for table in sorted(shared)]

    best_for_old: dict[str, tuple[str, float]] = {}
    best_for_new: dict[str, tuple[str, float]] = {}
    for old_name, old in removed.items():
        if old.db_table in shared:
            continue
        for new_name, new in added.items():
            if new.db_table in shared:
                continue
            score = _model_rename_score(old, new)
            if score < threshold:
                continue
            if old_name not in best_for_old or score > best_for_old[old_name][1]:
                best_for_old[old_name] = (new_name, score)
            if new_name not in best_for_new or score > best_for_new[new_name][1]:
                best_for_new[new_name] = (old_name, score)

    pairs.extend(
        (old, new)
        for old, (new, _) in best_for_old.items()
        if best_for_new[new][0] == old
    )
    return sorted(pairs)


def score_candidate(old_name: str, old_fs, new_name: str, new_fs) -> float:
    """Score how likely (old_name -> new_name) is a rename."""
    if not supports_type_change(old_fs.field_type, new_fs.field_type):
        return -1.0

    old_opts = _options_with_type(old_fs)
    new_opts = _options_with_type(new_fs)

    # Short-circuit: very strong signals
    if old_opts.get("db_column") and old_opts["db_column"] == new_opts.get("db_column"):
        return 100.0

    score = 50.0 * _name_similarity(old_name, new_name)

    if (
        old_fs.field_type in FK_TYPES
        and new_fs.field_type in FK_TYPES
        and old_opts.get("related_table") == new_opts.get("related_table")
    ):
        score += 20.0

    if old_opts.get("primary_key") == new_opts.get("primary_key"):
        score += 10.0

    score += 5.0 * sum(
        int(old_opts.get(k) == new_opts.get(k)) for k in ("null", "unique", "index")
    )

    if old_fs.field_type == "CharField":
        ol, nl = old_opts.get("max_length"), new_opts.get("max_length")
        if ol is not None and nl is not None and ol == nl:
            score += 10.0
    elif (
        old_fs.field_type == "DecimalField"
        and old_opts.get("max_digits") == new_opts.get("max_digits")
        and old_opts.get(
            "decimal_places",
        )
        == new_opts.get("decimal_places")
    ):
        score += 10.0

    # Small hints: name matches db_column on either side
    if old_opts.get("db_column") == new_name:
        score += 4.0
    if new_opts.get("db_column") == old_name:
        score += 4.0

    return score


def _build_fk_dependency_graph(
    model_states: dict[str, ModelState],
) -> tuple[dict[str, set[str]], dict[tuple[str, str], list[FKDependencyEdge]]]:
    """Build FK dependencies and edge metadata used for cycle diagnostics."""
    table_to_model = {ms.db_table.lower(): name for name, ms in model_states.items()}

    deps: dict[str, set[str]] = {name: set() for name in model_states}
    edges_by_pair: dict[tuple[str, str], list[FKDependencyEdge]] = defaultdict(list)

    for src_model, ms in model_states.items():
        for field_state in ms.field_states.values():
            if field_state.field_type not in FK_TYPES or not field_state.db_constraint:
                continue
            related_table = (field_state.related_table or "").lower()
            if related_table not in table_to_model:
                continue
            dst_model = table_to_model[related_table]
            if dst_model == src_model:
                # We keep self-FK edges out of ordering so self-referential
                # models remain creatable in a single CreateModel operation.
                continue
            deps[src_model].add(dst_model)
            edges_by_pair[(src_model, dst_model)].append(
                FKDependencyEdge(
                    src_model=src_model,
                    src_table=ms.db_table,
                    src_field=field_state.name,
                    dst_model=dst_model,
                    dst_table=model_states[dst_model].db_table,
                    field_type=field_state.field_type,
                ),
            )

    for edge_list in edges_by_pair.values():
        edge_list.sort(key=lambda edge: (edge.src_field.casefold(), edge.field_type))

    return deps, dict(edges_by_pair)


def _strongly_connected_components(
    deps: dict[str, set[str]],
    nodes: set[str],
) -> list[set[str]]:
    """Return SCCs for `nodes` in stable order using Tarjan's algorithm."""
    index = 0
    stack: list[str] = []
    on_stack: set[str] = set()
    indices: dict[str, int] = {}
    lowlinks: dict[str, int] = {}
    components: list[set[str]] = []

    def strongconnect(node: str) -> None:
        nonlocal index
        indices[node] = index
        lowlinks[node] = index
        index += 1
        stack.append(node)
        on_stack.add(node)

        for neighbor in sorted(deps.get(node, set()) & nodes, key=str.casefold):
            if neighbor not in indices:
                strongconnect(neighbor)
                lowlinks[node] = min(lowlinks[node], lowlinks[neighbor])
            elif neighbor in on_stack:
                lowlinks[node] = min(lowlinks[node], indices[neighbor])

        if lowlinks[node] != indices[node]:
            return

        component: set[str] = set()
        while stack:
            member = stack.pop()
            on_stack.remove(member)
            component.add(member)
            if member == node:
                break
        components.append(component)

    for node in sorted(nodes, key=str.casefold):
        if node not in indices:
            strongconnect(node)

    components.sort(key=lambda component: min(component, key=str.casefold).casefold())
    return components


def _cycle_components(deps: dict[str, set[str]], nodes: set[str]) -> list[set[str]]:
    """Return SCCs that represent real cycles."""
    cycle_components: list[set[str]] = []
    for component in _strongly_connected_components(deps, nodes):
        if len(component) > 1:
            cycle_components.append(component)
            continue
        model_name = next(iter(component))
        if model_name in deps.get(model_name, set()):
            cycle_components.append(component)
    return cycle_components


def _witness_cycle_for_component(
    deps: dict[str, set[str]],
    component: set[str],
) -> list[str]:
    """Build one deterministic witness cycle path for an SCC."""
    start = min(component, key=str.casefold)
    path: list[str] = [start]

    def dfs(node: str) -> bool:
        neighbors = sorted(deps.get(node, set()) & component, key=str.casefold)
        for neighbor in neighbors:
            if neighbor == start and len(path) > 1:
                path.append(start)
                return True
            if neighbor in path:
                continue
            path.append(neighbor)
            if dfs(neighbor):
                return True
            path.pop()
        return False

    if dfs(start):
        return path

    # We should not hit this fallback for SCCs, but we keep it as a stable
    # guardrail to avoid raising a secondary internal error.
    if start in deps.get(start, set()):
        return [start, start]
    return [start, start]


def _witness_cycle_fields(
    cycle_path: list[str],
    edges_by_pair: dict[tuple[str, str], list[FKDependencyEdge]],
) -> str:
    """Render a cycle witness path using concrete FK field names."""
    field_hops: list[str] = []
    for index in range(len(cycle_path) - 1):
        src_model = cycle_path[index]
        dst_model = cycle_path[index + 1]
        edges = edges_by_pair.get((src_model, dst_model), [])
        if edges:
            edge = edges[0]
            field_hops.append(f"{edge.src_model}.{edge.src_field}")
            continue
        field_hops.append(src_model)

    field_hops.append(cycle_path[-1])
    return " -> ".join(field_hops)


def _toposort_models_by_fk(model_states: dict[str, ModelState]) -> list[str]:
    """Return model names ordered by foreign key dependencies.

    Models are sorted so that tables referenced by foreign keys are created
    before the tables that depend on them. Cycles are detected and rejected.
    """
    deps, edges_by_pair = _build_fk_dependency_graph(model_states)
    remaining_deps = {name: set(values) for name, values in deps.items()}

    # Kahn's algorithm for topological sorting
    ready = sorted([name for name, values in remaining_deps.items() if not values])
    out: list[str] = []
    while ready:
        model_name = ready.pop(0)
        out.append(model_name)
        for candidate in list(remaining_deps.keys()):
            if model_name in remaining_deps[candidate]:
                remaining_deps[candidate].remove(model_name)
                if (
                    not remaining_deps[candidate]
                    and candidate not in out
                    and candidate not in ready
                ):
                    ready.append(candidate)
                    ready.sort()

    if len(out) != len(model_states):
        unresolved = {
            model_name for model_name, values in remaining_deps.items() if values
        }
        components = _cycle_components(remaining_deps, unresolved)
        cycles = [
            _witness_cycle_for_component(remaining_deps, component)
            for component in components
        ]
        cycle_nodes = {node for cycle in cycles for node in cycle[:-1]}
        blocked_models = sorted(unresolved - cycle_nodes, key=str.casefold)

        cycle_label = "cycle" if len(cycles) == 1 else "cycles"
        lines = [
            f"CreateModel dependency cycle detected ({len(cycles)} {cycle_label}).",
        ]
        for idx, cycle in enumerate(cycles, start=1):
            lines.append(f"Cycle {idx} (models): {' -> '.join(cycle)}")
            lines.append(
                f"Cycle {idx} (fields): {_witness_cycle_fields(cycle, edges_by_pair)}",
            )
        if blocked_models:
            lines.append(
                f"Blocked models (depend on cycles): {', '.join(blocked_models)}",
            )
        lines.append(
            "Either break the cycle (store FK on one side only) "
            "or implement a 2-phase FK add.",
        )
        msg = "\n".join(lines)
        raise InvalidMigrationError(msg)

    return out


# ----------------------------- Diff States ---------------------------------
def _resolved_db_column(fs: FieldState) -> str | None:
    """Return the physical DB column name for a field, if derivable."""
    col = fs.db_column
    if col:
        return col
    if fs.field_type in FK_TYPES:
        return f"{fs.name}_id"
    return None


def _rename_or_alter_field_op(  # noqa: PLR0913
    *,
    model_name: str,
    db_table: str,
    old_name: str,
    new_name: str,
    old_fs: FieldState,
    new_fs: FieldState,
) -> Operation:
    """Return a RenameField or AlterField op depending on attribute changes."""
    # A bare RENAME COLUMN leaves derived object names unchanged. AlterField
    # carries enough context to keep them in sync, or to skip SQL altogether
    # when only the Python attribute changed.
    needs_context = (
        old_fs.index
        or old_fs.unique
        or old_fs.field_type in FK_TYPES
        or old_fs.db_column is not None
    )
    if _same_except_name(old_fs, new_fs) and not needs_context:
        old_col = _resolved_db_column(old_fs)
        new_col = _resolved_db_column(new_fs)
        old_db_column = old_col if old_col and old_col != old_name else None
        new_db_column = new_col if new_col and new_col != new_name else None
        return RenameField(
            model_name=model_name,
            db_table=db_table,
            old_name=old_name,
            new_name=new_name,
            old_db_column=old_db_column,
            new_db_column=new_db_column,
        )
    old_opts, new_opts = _options_for_change(old_fs, new_fs)
    return AlterField(
        model_name=model_name,
        db_table=db_table,
        field_name=old_name,
        old_options=old_opts,
        new_options=new_opts,
        new_name=new_name,
        explicit=True,
    )


def _diff_model_fields(
    ops: list[Operation],
    *,
    old_model: ModelState,
    new_model: ModelState,
    model_name: str,
    rename_map: dict[str, str] | None,
) -> None:
    """Append field operations to transform old_model -> new_model."""
    rename_map = rename_map or {}

    old_fields = _schema_fields(old_model)
    new_fields = _schema_fields(new_model)

    removed_names = set(old_fields.keys() - new_fields.keys())
    added_names = set(new_fields.keys() - old_fields.keys())

    # Apply user-confirmed renames first
    for old_name, new_name in list(rename_map.items()):
        if old_name in removed_names and new_name in added_names:
            old_fs = old_fields[old_name]
            new_fs = new_fields[new_name]
            ops.append(
                _rename_or_alter_field_op(
                    model_name=model_name,
                    db_table=new_model.db_table,
                    old_name=old_name,
                    new_name=new_name,
                    old_fs=old_fs,
                    new_fs=new_fs,
                ),
            )

            removed_names.remove(old_name)
            added_names.remove(new_name)
        # else: ignore invalid pairs silently

    # Remaining removed -> RemoveField
    for fname in sorted(removed_names):
        fs = old_fields[fname]
        col = _resolved_db_column(fs)
        db_column = col if col and col != fs.name else None
        ops.append(
            RemoveField(
                model_name=model_name,
                db_table=new_model.db_table,
                field_name=fname,
                db_column=db_column,
            ),
        )

    # Remaining added -> AddField
    for fname in sorted(added_names):
        fs = new_fields[fname]
        ops.append(
            AddField(
                model_name=model_name,
                db_table=new_model.db_table,
                field_name=fs.name,
                field_type=fs.field_type,
                options=creation_options(fs),
            ),
        )

    # Unchanged names but modified attributes -> AlterField
    for fname in sorted(old_fields.keys() & new_fields.keys()):
        old_fs = old_fields[fname]
        new_fs = new_fields[fname]

        old_opts, new_opts = _options_for_change(old_fs, new_fs)

        if old_opts != new_opts:
            ops.append(
                AlterField(
                    model_name=model_name,
                    db_table=new_model.db_table,
                    field_name=fname,
                    old_options=old_opts,
                    new_options=new_opts,
                    explicit=True,
                ),
            )


def _diff_model_indexes(
    ops: list[Operation],
    *,
    old_model: ModelState,
    new_model: ModelState,
) -> None:
    """Append index operations to transform old_model indexes -> new_model indexes."""

    def by_name(model: ModelState) -> dict[str, IndexState]:
        return {
            index.name
            or default_index_name(
                model.db_table,
                index.columns,
                unique=index.unique,
            ): index
            for index in _model_indexes(model)
        }

    old_indexes = by_name(old_model)
    new_indexes = by_name(new_model)
    if old_model.db_table != new_model.db_table:
        # RenameModel runs first. Any subsequent replacement or removal (and
        # its reverse) must address the index by its post-rename name.
        for old, new in _rename_pairs_for_model_indexes(
            old_model,
            new_db_table=new_model.db_table,
        ):
            if old in old_indexes:
                old_indexes[new] = old_indexes.pop(old)

    for name in sorted(old_indexes.keys() | new_indexes.keys()):
        old = old_indexes.get(name)
        new = new_indexes.get(name)
        if old and new and old.semantic_key == new.semantic_key:
            continue
        if old:
            ops.append(
                RemoveIndex(
                    model_name=new_model.name,
                    db_table=new_model.db_table,
                    name=name,
                    columns=old.columns,
                    unique=old.unique,
                ),
            )
        if new:
            ops.append(
                CreateIndex(
                    model_name=new_model.name,
                    db_table=new_model.db_table,
                    columns=new.columns,
                    unique=new.unique,
                    name=name,
                ),
            )


def _constraint_groups(
    model: ModelState,
) -> dict[tuple[Any, ...], list[tuple[str, ConstraintState]]]:
    """Group by physical definition but use the name emitted by ADD CONSTRAINT.

    The renderer derives unnamed constraints from logical fields, then maps
    their columns to SQL. Using author_id in a name built from author would
    make DROP CONSTRAINT IF EXISTS quietly leave the old rule in place.
    """
    groups = defaultdict(list)
    for constraint in model.constraints:
        key = _normalize_constraint_state(model, constraint).semantic_key
        name = constraint_db_name(model.db_table, constraint)
        groups[key].append((name, constraint))
    for group in groups.values():
        group.sort(key=lambda pair: pair[0])
    return groups


def _diff_model_constraints(
    ops: list[Operation],
    *,
    old_model: ModelState,
    new_model: ModelState,
    model_name: str,
) -> None:
    """Append constraint operations to transform old_model constraints -> new_model."""
    old_groups = _constraint_groups(old_model)
    new_groups = _constraint_groups(new_model)
    for key in sorted(old_groups.keys() | new_groups.keys()):
        old_group = old_groups.get(key, [])
        new_group = new_groups.get(key, [])
        shared = min(len(old_group), len(new_group))

        for index in range(shared):
            old_name, old_constraint = old_group[index]
            new_name, new_constraint = new_group[index]
            # A renamed Python field can keep its source_field and a named
            # constraint. Replay still needs the new logical field reference.
            if old_name != new_name or old_constraint != new_constraint:
                ops.append(
                    RenameConstraint(
                        model_name=model_name,
                        db_table=new_model.db_table,
                        old_name=old_name,
                        new_name=new_name,
                        old_constraint=old_constraint,
                        new_constraint=new_constraint,
                    ),
                )

        for name, constraint in old_group[shared:]:
            columns, fks = _constraint_column_hints(old_model, constraint)
            ops.append(
                RemoveConstraint(
                    model_name=model_name,
                    db_table=new_model.db_table,
                    constraint=constraint,
                    name=name,
                    field_column_map=columns,
                    fk_fields=fks,
                ),
            )

        for name, constraint in new_group[shared:]:
            columns, fks = _constraint_column_hints(new_model, constraint)
            ops.append(
                AddConstraint(
                    model_name=model_name,
                    db_table=new_model.db_table,
                    constraint=constraint,
                    name=name,
                    field_column_map=columns,
                    fk_fields=fks,
                ),
            )


# ----------------------------- Diff States ---------------------------------


def _diff_many_to_many(
    from_state: ProjectState,
    to_state: ProjectState,
) -> tuple[list[Operation], list[Operation]]:
    """Plan association drops before model changes and creations/edits after them."""
    old = from_state.many_to_many
    new = to_state.many_to_many
    removed = set(old) - set(new)
    added = set(new) - set(old)
    before = []
    after = []
    pairs = [(key, key) for key in sorted(set(old) & set(new))]
    # A logical relationship rename can retain the same physical table.
    for old_key in sorted(removed):
        matches = [
            key
            for key in added
            if (new[key].through, new[key].owner_table, new[key].related_table)
            == (
                old[old_key].through,
                old[old_key].owner_table,
                old[old_key].related_table,
            )
        ]
        if len(matches) == 1:
            new_key = matches[0]
            pairs.append((old_key, new_key))
            added.remove(new_key)
    removed -= {old_key for old_key, _ in pairs}
    for old_key in sorted(removed):
        # Avoid accidental data loss when both relationship identity and through
        # name change, or a registered model takes ownership of a join table.
        if any(
            new[key].through == old[old_key].through
            or (new[key].owner_table, new[key].related_table)
            == (old[old_key].owner_table, old[old_key].related_table)
            for key in added
        ):
            msg = (
                f"Ambiguous many-to-many rename for {old_key}. "
                "Change the relationship name and through table in separate migrations."
            )
            raise InvalidMigrationError(msg)
        if old[old_key].managed and any(
            model.db_table == old[old_key].through
            for model in to_state.model_states.values()
        ):
            msg = (
                "Unsupported transfer of implicit through table "
                f"{old[old_key].through!r} "
                "to an explicit model."
            )
            raise InvalidMigrationError(msg)
        before.append(RemoveManyToMany(old[old_key].to_dict()))
    for old_key, new_key in pairs:
        previous, current = old[old_key].to_dict(), new[new_key].to_dict()
        rebuild = any(
            previous[key] != current[key]
            for key in (
                "through",
                "backward_key",
                "forward_key",
                "db_constraint",
                "on_delete",
            )
        )
        current["named_fk"] = (
            current["db_constraint"] if rebuild else previous["named_fk"]
        )
        if previous != current:
            after.append(AlterManyToMany(previous, current))
    for key in sorted(added):
        if new[key].managed and any(
            model.db_table == new[key].through
            for model in from_state.model_states.values()
        ):
            msg = (
                f"Unsupported transfer of explicit through table {new[key].through!r} "
                "to an implicit relation."
            )
            raise InvalidMigrationError(msg)
        relationship = new[key].to_dict()
        relationship["named_fk"] = new[key].managed and new[key].db_constraint
        after.append(CreateManyToMany(relationship))
    return before, after


# None denotes the schema-wide relation namespace. A table name denotes
# that table's constraint namespace, shared by every kind of constraint.
type _ObjectNames = set[tuple[str | None, str]]


def _identifier(name: str) -> str:
    """Compare names as PostgreSQL stores them, including the byte limit."""
    return name.encode("utf-8")[:63].decode("utf-8", errors="ignore")


def _constraint_names(table: str, name: str, kind: ConstraintKind) -> _ObjectNames:
    physical = _identifier(name)
    names: _ObjectNames = {(table.lower(), physical)}
    if kind != ConstraintKind.CHECK:
        names.add((None, physical))
    return names


def _field_names(table: str, field: str, opts: dict, field_type: str) -> _ObjectNames:
    """Count a UNIQUE's backing index instead of a redundant field index."""
    if opts.get("primary_key") or not (opts.get("unique") or opts.get("index")):
        return set()
    column = opts.get("db_column") or (
        f"{field}_id" if field_type in FK_TYPES else field
    )
    unique = bool(opts.get("unique"))
    name = default_index_name(table, (column,), unique=unique)
    if unique:
        return _constraint_names(table, name, ConstraintKind.UNIQUE)
    return {(None, _identifier(name))}


def _model_object_names(model: ModelState) -> Iterator[tuple[str | None, str]]:
    """Yield the table, standalone indexes, constraints and backing indexes."""
    table = model.db_table.lower()
    yield None, table
    for index in _model_indexes(model):
        yield None, index.name or default_index_name(
            table,
            index.columns,
            unique=index.unique,
        )
    for fs in _schema_fields(model).values():
        if fs.index or fs.unique:
            yield from _field_names(table, fs.name, fs.options, fs.field_type)
    for constraint in model.constraints:
        name = constraint_db_name(table, constraint)
        yield from _constraint_names(table, name, constraint.kind)


def _relation_names(state: ProjectState) -> set[str]:
    """Validate both namespaces and return occupied schema-wide names."""
    owners: dict[str, str] = {}

    def reserve(name: str, owner: str) -> None:
        physical = _identifier(name)
        if physical in owners:
            msg = (
                f"Conflicting PostgreSQL relation name {physical!r} "
                f"on {owners[physical]} and {owner}. Use distinct names."
            )
            raise InvalidMigrationError(msg)
        owners[physical] = owner

    for model in state.model_states.values():
        constraints = set()
        for scope, name in _model_object_names(model):
            if scope is None:
                reserve(name, model.name)
            elif name in constraints:
                msg = f"Conflicting constraint name {name!r} on table {scope!r}."
                raise InvalidMigrationError(msg)
            else:
                constraints.add(name)
    for rel in state.many_to_many.values():
        if rel.managed:
            reserve(rel.through, rel.key)
            if rel.unique:
                keys = (rel.backward_key, rel.forward_key)
                reserve(default_index_name(rel.through, keys, unique=True), rel.key)
    return set(owners)


def _object_changes(op: Operation) -> tuple[_ObjectNames, _ObjectNames]:
    """Return names held before and after each operation in the change phase."""
    if isinstance(op, RenameConstraint):
        return (
            _constraint_names(op.db_table, op.old_name, op.old_constraint.kind),
            _constraint_names(op.db_table, op.new_name, op.new_constraint.kind),
        )
    if isinstance(op, AlterField):
        old, new = op.old_options, op.new_options
        return (
            _field_names(op.db_table, op.field_name, old, old["type"]),
            _field_names(op.db_table, op.new_name or op.field_name, new, new["type"]),
        )
    if isinstance(op, AddField):
        return set(), _field_names(
            op.db_table,
            op.field_name,
            op.options,
            op.field_type,
        )
    if isinstance(op, CreateModel):
        names: _ObjectNames = {(None, _identifier(op.db_table.lower()))}
        for field, kind, opts in op.fields:
            names.update(_field_names(op.db_table, field, opts, kind))
        return set(), names
    return set(), set()


def _order_object_changes(changes: list[Operation]) -> list[Operation]:
    """Move only the operations needed to free an occupied destination.

    Preserve the existing FK order for new tables. Reversing the result
    releases each destination before its previous owner reclaims it.
    """
    releases = {}
    claims = []
    for index, op in enumerate(changes):
        old, new = _object_changes(op)
        for key in old - new:
            releases[key] = index
        claims.append(new - old)

    ordered = []
    visiting = set()
    done = set()

    def emit(index: int) -> None:
        if index in done:
            return
        if index in visiting:
            names = sorted({name for _, name in claims[index]})
            msg = (
                f"Overlapping constraint renames or field index changes at {names!r}. "
                "Use a temporary name in a separate migration."
            )
            raise InvalidMigrationError(msg)
        visiting.add(index)
        dependencies = {releases[key] for key in claims[index] if key in releases}
        for dependency in sorted(dependencies):
            emit(dependency)
        visiting.remove(index)
        done.add(index)
        ordered.append(changes[index])

    for index in range(len(changes)):
        emit(index)
    return ordered


def _model_rename(
    old: ModelState,
    new: ModelState,
    state: ProjectState,
    occupied: set[str],
) -> RenameModel:
    """Plan a class rename, a Meta.table rename, or both."""
    if old.db_table != new.db_table and any(
        old.db_table in (rel.owner_table, rel.related_table, rel.through)
        for rel in state.many_to_many.values()
    ):
        msg = (
            f"Renaming model table {old.db_table!r} with tracked many-to-many "
            "relations requires a custom migration. References must be preserved."
        )
        raise InvalidMigrationError(msg)
    rename = RenameModel(
        old_name=old.name,
        new_name=new.name,
        old_db_table=old.db_table,
        new_db_table=new.db_table,
        index_renames=_rename_pairs_for_model_indexes(old, new_db_table=new.db_table),
        constraint_renames=_rename_pairs_for_field_constraints(
            old,
            new_db_table=new.db_table,
        ),
    )
    if old.db_table != new.db_table:
        destinations = {new.db_table, *(dst for _, dst in rename.index_renames)}
        # A UNIQUE constraint rename also renames its backing index.
        destinations.update(
            dst for _, dst in rename.constraint_renames if dst.endswith("_uniq")
        )
        if conflict := occupied & destinations:
            msg = (
                f"Overlapping table or index rename to {sorted(conflict)!r}. "
                "Release the name in a separate migration."
            )
            raise InvalidMigrationError(msg)
    return rename


def diff_states(
    from_state: ProjectState,
    to_state: ProjectState,
    *,
    rename_map: dict[str, dict[str, str]] | None = None,
) -> list[Operation]:
    """Compute operations to migrate from `from_state` to `to_state`."""
    ops: list[Operation] = []
    rename_map = rename_map or {}
    association_drops, association_changes = _diff_many_to_many(from_state, to_state)

    from_models = from_state.model_states
    to_models = to_state.model_states

    old_extensions = _project_extensions(from_state)
    new_extensions = _project_extensions(to_state)
    ops.extend(
        AddExtension(extension=new_extensions[extension_name])
        for extension_name in sorted(new_extensions.keys() - old_extensions.keys())
    )
    ops.extend(association_drops)

    removed = {
        key: from_models[key] for key in sorted(from_models.keys() - to_models.keys())
    }
    added = {
        key: to_models[key] for key in sorted(to_models.keys() - from_models.keys())
    }
    existing = [(key, key) for key in sorted(from_models.keys() & to_models.keys())]
    for old_name, new_name in _detect_model_renames(removed, added):
        existing.append((old_name, new_name))
        del removed[old_name]
        del added[new_name]

    # A name may move between otherwise unrelated models. Plan releases
    # across the entire schema before assigning any replacement names.
    _relation_names(to_state)
    occupied = _relation_names(from_state)
    fields: list[Operation] = []
    objects: list[Operation] = []
    for old_name, new_name in existing:
        old, new = from_models[old_name], to_models[new_name]
        if old_name != new_name or old.db_table != new.db_table:
            ops.append(_model_rename(old, new, from_state, occupied))
        _diff_model_fields(
            fields,
            old_model=old,
            new_model=new,
            model_name=new_name,
            rename_map=rename_map.get(new_name) or rename_map.get(old_name),
        )
        _diff_model_indexes(objects, old_model=old, new_model=new)
        _diff_model_constraints(
            objects,
            old_model=old,
            new_model=new,
            model_name=new_name,
        )

    # Remove dependent objects before their columns. Surviving tables can
    # still point at a removed table, so detach those FKs before DROP TABLE.
    ops.extend(op for op in objects if isinstance(op, (RemoveIndex, RemoveConstraint)))
    ops.extend(op for op in fields if isinstance(op, RemoveField))
    ops.extend(
        RemoveModel(name=name, db_table=removed[name].db_table)
        for name in reversed(_toposort_models_by_fk(removed))
    )

    changes: list[Operation] = []
    additions: list[Operation] = []
    for name in _toposort_models_by_fk(added):
        new_model = added[name]
        changes.append(CreateModel.from_model_state(new_model))
        additions.extend(
            CreateIndex(
                model_name=new_model.name,
                db_table=new_model.db_table,
                columns=index.columns,
                unique=index.unique,
                name=index.name,
            )
            for index in sorted(
                _model_indexes(new_model),
                key=lambda value: (
                    value.columns,
                    value.unique,
                    value.name or "",
                    value.index_type,
                    value.extra,
                ),
            )
        )
        _diff_model_constraints(
            additions,
            old_model=ModelState(
                name=new_model.name,
                db_table=new_model.db_table,
                field_states={},
            ),
            new_model=new_model,
            model_name=new_model.name,
        )

    changes.extend(op for op in fields if not isinstance(op, RemoveField))
    changes.extend(op for op in objects if isinstance(op, RenameConstraint))
    ops.extend(_order_object_changes(changes))
    ops.extend(additions)
    ops.extend(op for op in objects if isinstance(op, (CreateIndex, AddConstraint)))
    ops.extend(association_changes)
    ops.extend(
        RemoveExtension(extension=old_extensions[name])
        for name in sorted(old_extensions.keys() - new_extensions.keys())
    )
    return ops

"""Tests for topological ordering of model creation and removal.

Verifies that CreateModel and RemoveModel operations respect foreign key
dependencies, including multi-level graphs and cycle detection.
"""

from graphlib import CycleError, TopologicalSorter

import pytest
from hypothesis import given
from hypothesis import strategies as st

from tortoisemarch.differ import diff_states
from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.model_state import (
    ConstraintState,
    FieldState,
    IndexState,
    ModelState,
    ProjectState,
)
from tortoisemarch.operations import CreateIndex, CreateModel, RemoveIndex, RemoveModel


def _ps(*models: ModelState) -> ProjectState:
    """Build a ProjectState from the given model states."""
    return ProjectState(model_states={m.name: m for m in models})


def _pk() -> FieldState:
    """Return a minimal integer primary key field."""
    return FieldState(name="id", field_type="IntField", primary_key=True)


def _fk(name: str, related_table: str) -> FieldState:
    """Return a nullable FK field pointing at `related_table`."""
    return FieldState(
        name=name,
        field_type="ForeignKeyFieldInstance",
        null=True,
        related_table=related_table,
        to_field="id",
        on_delete="CASCADE",
    )


def _model(
    name: str,
    table: str,
    *,
    fk_name: str | None = None,
    fk_table: str | None = None,
) -> ModelState:
    """Build a model with an `id` PK and an optional FK field."""
    fields = {"id": _pk()}
    if fk_name and fk_table:
        fields[fk_name.lower()] = _fk(fk_name, fk_table)
    return ModelState(name=name, db_table=table, field_states=fields)


@st.composite
def _foreign_keys(draw):
    """Vary declaration order, fan-out, self references and enforcement."""
    names = draw(st.lists(st.sampled_from(list("ABCDEFGH")), min_size=1, unique=True))
    return {
        name: draw(st.dictionaries(st.sampled_from(names), st.booleans(), max_size=3))
        for name in names
    }


@given(_foreign_keys())
def test_dependency_order_and_cycles_match_python_graphlib(graph):
    """An independent graph algorithm decides whether an ordering is possible."""
    models = {}
    dependencies = {}
    for name, targets in graph.items():
        model = _model(name, name.lower())
        dependencies[name] = set()
        for target, enforced in targets.items():
            fk = _fk(f"link_{target.lower()}", target.lower())
            fk.db_constraint = enforced
            model.field_states[fk.name] = fk
            # A table can reference itself in its own CREATE TABLE statement.
            if enforced and target != name:
                dependencies[name].add(target)
        models[name] = model

    empty, project = ProjectState(), ProjectState(models)
    try:
        TopologicalSorter(dependencies).prepare()
    except CycleError:
        with pytest.raises(InvalidMigrationError, match="dependency cycle"):
            diff_states(empty, project)
        return

    creates = diff_states(empty, project)
    assert creates == diff_states(empty, _ps(*reversed(models.values())))
    order = [op.name for op in creates]
    assert sorted(order) == sorted(graph)
    for name, parents in dependencies.items():
        assert all(order.index(parent) < order.index(name) for parent in parents)
    assert [op.name for op in diff_states(project, empty)] == order[::-1]


def test_create_model_ordering_respects_fk_dependencies():
    """Test that parent tables are created before tables that reference them."""
    parent = ModelState(
        name="Parent",
        db_table="parent",
        field_states={
            "id": FieldState(
                name="id",
                field_type="UUIDField",
                primary_key=True,
                unique=True,
                index=True,
                default="python_callable",
            ),
        },
    )

    child = ModelState(
        name="Child",
        db_table="child",
        field_states={
            "id": FieldState(
                name="id",
                field_type="UUIDField",
                primary_key=True,
                unique=True,
                index=True,
                default="python_callable",
            ),
            "parent": FieldState(
                name="parent",
                field_type="ForeignKeyFieldInstance",
                db_column="parent_id",
                related_table="parent",
                related_model="x.Parent",
                to_field="id",
                referenced_type="UUIDField",
                on_delete="CASCADE",
            ),
        },
    )

    ops = diff_states(ProjectState(model_states={}), _ps(parent, child))
    create_ops = [op for op in ops if isinstance(op, CreateModel)]

    assert [op.db_table for op in create_ops] == ["parent", "child"]


def test_remove_model_ordering_is_reverse_dependency_order():
    """Test that dependent tables are removed before the tables they reference."""
    parent = ModelState(
        name="Parent",
        db_table="parent",
        field_states={
            "id": FieldState(
                name="id",
                field_type="UUIDField",
                primary_key=True,
                unique=True,
                index=True,
                default="python_callable",
            ),
        },
    )

    child = ModelState(
        name="Child",
        db_table="child",
        field_states={
            "id": FieldState(
                name="id",
                field_type="UUIDField",
                primary_key=True,
                unique=True,
                index=True,
                default="python_callable",
            ),
            "parent": FieldState(
                name="parent",
                field_type="ForeignKeyFieldInstance",
                db_column="parent_id",
                related_table="parent",
                related_model="x.Parent",
                to_field="id",
                referenced_type="UUIDField",
                on_delete="CASCADE",
            ),
        },
    )

    ops = diff_states(_ps(parent, child), ProjectState(model_states={}))
    remove_ops = [op for op in ops if isinstance(op, RemoveModel)]

    assert [op.db_table for op in remove_ops] == ["child", "parent"]


def test_create_model_topological_sort_multi_level():
    """Test that CreateModel operations are ordered across multi-level FK chains."""
    a = ModelState(
        name="A",
        db_table="a",
        field_states={
            "id": FieldState(
                name="id",
                field_type="IntField",
                primary_key=True,
            ),
        },
    )

    b = ModelState(
        name="B",
        db_table="b",
        field_states={
            "id": FieldState(
                name="id",
                field_type="IntField",
                primary_key=True,
            ),
            "a": FieldState(
                name="a",
                field_type="ForeignKeyFieldInstance",
                related_table="a",
                to_field="id",
                referenced_type="IntField",
            ),
        },
    )

    c = ModelState(
        name="C",
        db_table="c",
        field_states={
            "id": FieldState(
                name="id",
                field_type="IntField",
                primary_key=True,
            ),
            "b": FieldState(
                name="b",
                field_type="ForeignKeyFieldInstance",
                related_table="b",
                to_field="id",
                referenced_type="IntField",
            ),
        },
    )

    ops = diff_states(
        ProjectState(model_states={}),
        ProjectState(model_states={"A": a, "B": b, "C": c}),
    )

    create_ops = [op.db_table for op in ops if isinstance(op, CreateModel)]
    assert create_ops == ["a", "b", "c"]


def test_create_model_cycle_detection():
    """Test that cyclic foreign key dependencies cause migration generation to fail."""
    a = ModelState(
        name="A",
        db_table="a",
        field_states={
            "id": FieldState(
                name="id",
                field_type="IntField",
                primary_key=True,
            ),
            "b": FieldState(
                name="b",
                field_type="ForeignKeyFieldInstance",
                related_table="b",
                to_field="id",
                referenced_type="IntField",
            ),
        },
    )

    b = ModelState(
        name="B",
        db_table="b",
        field_states={
            "id": FieldState(
                name="id",
                field_type="IntField",
                primary_key=True,
            ),
            "a": FieldState(
                name="a",
                field_type="ForeignKeyFieldInstance",
                related_table="a",
                to_field="id",
                referenced_type="IntField",
            ),
        },
    )

    with pytest.raises(InvalidMigrationError):
        diff_states(
            ProjectState(model_states={}),
            ProjectState(model_states={"A": a, "B": b}),
        )


def test_create_model_cycle_message_includes_exact_path_and_blocked_models():
    """Cycle errors should expose witness model paths, fields, and blocked models."""
    to_state = ProjectState(
        model_states={
            "TableA": _model("TableA", "table_a", fk_name="b_ref", fk_table="table_b"),
            "TableB": _model("TableB", "table_b", fk_name="c_ref", fk_table="table_c"),
            "TableC": _model("TableC", "table_c", fk_name="a_ref", fk_table="table_a"),
            "TableD": _model("TableD", "table_d", fk_name="c_ref", fk_table="table_c"),
        },
    )

    with pytest.raises(InvalidMigrationError) as excinfo:
        diff_states(ProjectState(model_states={}), to_state)

    msg = str(excinfo.value)
    assert "CreateModel dependency cycle detected (1 cycle)." in msg
    assert "Cycle 1 (models): TableA -> TableB -> TableC -> TableA" in msg
    assert (
        "Cycle 1 (fields): TableA.b_ref -> TableB.c_ref -> TableC.a_ref -> TableA"
    ) in msg
    assert "Blocked models (depend on cycles): TableD" in msg


def test_create_model_allows_self_referential_fk():
    """Self-referential FKs should not be treated as dependency cycles."""
    node = ModelState(
        name="Node",
        db_table="node",
        field_states={
            "id": FieldState(
                name="id",
                field_type="IntField",
                primary_key=True,
            ),
            "parent": FieldState(
                name="parent",
                field_type="ForeignKeyFieldInstance",
                related_table="node",
                to_field="id",
                referenced_type="IntField",
                null=True,
            ),
        },
    )

    ops = diff_states(
        ProjectState(model_states={}),
        ProjectState(model_states={"Node": node}),
    )
    create_ops = [op for op in ops if isinstance(op, CreateModel)]
    assert [op.db_table for op in create_ops] == ["node"]


def test_create_model_column_order_is_stable_and_human_friendly():
    """Test CreateModel orders columns deterministically with PK first and FKs last."""
    ms = ModelState(
        name="Thing",
        db_table="thing",
        field_states={
            "id": FieldState(
                name="id",
                field_type="UUIDField",
                primary_key=True,
                unique=True,
            ),
            "created_at": FieldState(
                name="created_at",
                field_type="DatetimeField",
            ),
            "name": FieldState(
                name="name",
                field_type="CharField",
                max_length=100,
            ),
            "owner": FieldState(
                name="owner",
                field_type="ForeignKeyFieldInstance",
                related_table="user",
                to_field="id",
                referenced_type="UUIDField",
            ),
        },
    )

    op = CreateModel.from_model_state(ms)

    cols = [name for name, _, _ in op.fields]

    # Primary key first
    assert cols[0] == "id"

    # Scalar fields before relational fields
    assert cols.index("name") < cols.index("owner")

    # FK fields are last
    assert cols[-1] == "owner"


@given(st.permutations(["lookup_a", "lookup_b", "lookup_c"]))
def test_permuted_schema_index_names_are_released_before_reuse(names):
    """No step of a cross-table exchange can claim an occupied name."""

    def indexed_models(indexes):
        models = [_model(key, key.lower()) for key in "ABC"]
        for model, name in zip(models, indexes, strict=True):
            model.indexes = [IndexState(columns=("id",), name=name)]
        return _ps(*models)

    initial = sorted(names)
    state, target = indexed_models(initial), indexed_models(names)
    occupied = set(initial)
    for op in diff_states(state, target):
        if isinstance(op, RemoveIndex):
            occupied.remove(op.name)
        else:
            assert isinstance(op, CreateIndex)
            assert op.name not in occupied
            occupied.add(op.name)
        op.mutate_state(state)
    assert occupied == set(names)
    assert diff_states(state, target) == []


def test_reject_duplicate_backing_index_names_before_writing():
    """Unique constraints share the schema namespace with ordinary indexes."""
    a, b = _model("A", "a"), _model("B", "b")
    prefix = "雪" * 21
    a.constraints = [ConstraintState(kind="unique", columns=("id",), name=prefix + "a")]
    b.indexes = [IndexState(columns=("id",), name=prefix + "b")]
    with pytest.raises(InvalidMigrationError, match="Conflicting PostgreSQL relation"):
        diff_states(ProjectState(), _ps(a, b))


def test_reject_cyclic_constraint_renames():
    """Exchanging backing index names cannot be implemented as two renames."""

    def constraints(first, second):
        a, b = _model("A", "a"), _model("B", "b")
        a.constraints = [ConstraintState(kind="unique", columns=("id",), name=first)]
        b.constraints = [ConstraintState(kind="unique", columns=("id",), name=second)]
        return _ps(a, b)

    with pytest.raises(InvalidMigrationError, match="Overlapping constraint renames"):
        diff_states(constraints("one", "two"), constraints("two", "one"))


@pytest.mark.parametrize("new_table", [False, True])
def test_implicit_index_released_before_creating_table_or_column(*, new_table):
    """New table and column definitions can also claim an existing index name."""
    before = _model("AB", "a_b")
    before.field_states["c"] = FieldState("c", "IntField", index=True)
    after = _model("AB", "a_b")
    after.field_states["c"] = FieldState("c", "IntField")
    target = _model("A", "a")
    target.field_states["code"] = FieldState(
        "code",
        "IntField",
        index=True,
        db_column="b_c",
        null=True,
    )
    old = _ps(before) if new_table else _ps(before, _model("A", "a"))
    new = _ps(after, target)
    changes = diff_states(old, new)
    assert [op.db_table for op in changes] == ["a_b", "a"]
    for op in changes:
        op.mutate_state(old)
    assert diff_states(old, new) == []


def test_independent_check_constraint_does_not_reserve_an_index_name():
    """Only constraints on the same table compete for a CHECK's name."""
    a, b = _model("A", "a"), _model("B", "b")
    a.constraints = [ConstraintState(kind="check", check="id > 0", name="shared")]
    b.constraints = [ConstraintState(kind="unique", columns=("id",), name="shared")]
    assert diff_states(ProjectState(), _ps(a, b))

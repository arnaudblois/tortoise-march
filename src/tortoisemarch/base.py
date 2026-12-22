"""Base class used for migration files."""

from copy import deepcopy
from typing import ClassVar

from tortoise import BaseDBAsyncClient

from tortoisemarch.exceptions import InvalidMigrationError
from tortoisemarch.historical_models import historical_apps_from_state
from tortoisemarch.model_state import ProjectState
from tortoisemarch.operations import Operation, RunPython
from tortoisemarch.schema_editor import SchemaEditor


class BaseMigration:
    """Base class for migrations.

    Subclasses must define a list of operations. We use `@classmethod`
    so migrations can be applied directly on the class without needing
    to instantiate it, since migrations are static declarations rather
    than stateful objects.
    """

    operations: ClassVar[list[Operation]] = []

    # ---------------------------- internals -----------------------------

    @classmethod
    def _validated_ops(cls) -> list[Operation]:
        """Return the operation list after basic validation.

        Raises:
            InvalidMigrationError: if `operations` is not a list of Operation.

        """
        ops = cls.operations
        if not isinstance(ops, list):
            msg = f"{cls.__name__}.operations must be a list, got {type(ops).__name__}"
            raise InvalidMigrationError(msg)
        for i, op in enumerate(ops):
            if not isinstance(op, Operation):
                msg = (
                    f"{cls.__name__}.operations[{i}] is not an Operation "
                    f"(got {type(op).__name__})"
                )
                raise InvalidMigrationError(msg)
        return ops

    # ----------------------------- actions ------------------------------

    @staticmethod
    def _replace_state(target: ProjectState, source: ProjectState) -> None:
        """Replace one tracked project state with another.

        We copy every project-level field we track here so rollback paths keep
        the in-memory state aligned with the schema state seen by later
        operations and callers.
        """
        target.model_states = deepcopy(source.model_states)
        target.extensions = deepcopy(source.extensions)
        target.many_to_many = deepcopy(source.many_to_many)

    @classmethod
    async def apply(
        cls,
        conn: BaseDBAsyncClient,
        schema_editor: SchemaEditor,
        *,
        state: ProjectState | None = None,
        connection_name: str = "default",
    ) -> None:
        """Apply all operations in order.

        When `state` is provided, we keep it in sync after each successful
        operation so `RunPython` can access schema-accurate historical models.
        """
        for op in cls._validated_ops():
            if isinstance(op, RunPython) and state is not None:
                with historical_apps_from_state(
                    state,
                    connection_name=connection_name,
                ) as apps:
                    await op.apply(conn, schema_editor, apps=apps)
            else:
                await op.apply(conn, schema_editor)

            if state is not None:
                op.mutate_state(state)

    @classmethod
    async def unapply(
        cls,
        conn: BaseDBAsyncClient,
        schema_editor: SchemaEditor,
        *,
        state: ProjectState | None = None,
        previous_state: ProjectState | None = None,
        connection_name: str = "default",
    ) -> None:
        """Reverse all operations in reverse order, if reversible.

        Raises:
            NotReversibleMigrationError: if any operation cannot be reversed.

        """
        ops = cls._validated_ops()
        if state is None:
            for op in reversed(ops):
                await op.unapply(conn, schema_editor)
            return

        if previous_state is None:
            msg = "BaseMigration.unapply requires previous_state when state is tracked."
            raise InvalidMigrationError(msg)

        # Only a data operation consults historical models. Save the schema
        # at each such boundary instead of copying the entire project after
        # every column or index change. RunPython itself leaves state unchanged.
        snapshots: list[ProjectState] = []
        if any(isinstance(op, RunPython) for op in ops):
            working_state = deepcopy(previous_state)
            for op in ops:
                if isinstance(op, RunPython):
                    snapshots.append(deepcopy(working_state))
                else:
                    op.mutate_state(working_state)

        for op in reversed(ops):
            if isinstance(op, RunPython):
                with historical_apps_from_state(
                    snapshots.pop(),
                    connection_name=connection_name,
                ) as apps:
                    await op.unapply(conn, schema_editor, apps=apps)
            else:
                await op.unapply(conn, schema_editor)

        cls._replace_state(state, previous_state)

    @classmethod
    def mutate_state(cls, state: ProjectState) -> None:
        """Mutate the in-memory ProjectState by applying all operations."""
        for op in cls._validated_ops():
            op.mutate_state(state)

    @classmethod
    async def to_sql(
        cls,
        conn: BaseDBAsyncClient,
        schema_editor: SchemaEditor,
    ) -> list[str]:
        """Render SQL for all operations without executing them.

        Returns:
            A flat list of SQL statements.

        Notes:
            If an operation does not implement SQL rendering, a comment stub is
            included to make that explicit in previews.

        """
        statements: list[str] = []
        for op in cls._validated_ops():
            try:
                stmts = await op.to_sql(conn, schema_editor)
            except NotImplementedError:
                statements.append(f"-- No SQL preview for {op.__class__.__name__}")
                continue

            if isinstance(stmts, str):
                statements.append(stmts)
            elif stmts:
                statements.extend(stmts)

        return statements

    @classmethod
    async def unapply_to_sql(
        cls,
        conn: BaseDBAsyncClient,
        schema_editor: SchemaEditor,
    ) -> list[str]:
        """Render rollback SQL for all operations without executing them.

        We use explicit rollback SQL renderers here instead of calling
        `unapply(...)` with a recorder stub. That keeps `--sql` previews
        side-effect free even when a migration contains `RunPython`.
        """
        statements: list[str] = []
        for op in reversed(cls._validated_ops()):
            try:
                stmts = await op.to_sql_unapply(conn, schema_editor)
            except NotImplementedError:
                statements.append(
                    f"-- No rollback SQL preview for {op.__class__.__name__}",
                )
                continue

            if isinstance(stmts, str):
                statements.append(stmts)
            elif stmts:
                statements.extend(stmts)

        return statements

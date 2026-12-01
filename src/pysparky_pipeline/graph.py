"""Spark-independent graph construction and dependency inspection."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from types import MappingProxyType

from pysparky_pipeline.errors import (
    CircularDependencyError,
    DuplicateNodeError,
    UnknownNodeError,
    UnknownOutputError,
)
from pysparky_pipeline.node import Node, _function_name


@dataclass(frozen=True, slots=True, init=False)
class DependencyGraph:
    """An immutable graph inferred from explicitly registered callables.

    A function parameter is a graph dependency when its name matches a
    registered function. Other parameters are external inputs. The graph
    records input metadata but does not resolve runtime values or execute a
    function.
    """

    _nodes: tuple[Node, ...]
    _nodes_by_name: Mapping[str, Node]
    _children: Mapping[str, tuple[str, ...]]
    _levels: tuple[tuple[str, ...], ...]
    _external_inputs: tuple[str, ...]
    _required_external_inputs: tuple[str, ...]
    _optional_external_inputs: tuple[str, ...]

    def __init__(self, functions: Iterable[Callable[..., object]] = ()) -> None:
        """Build a graph from functions without invoking them."""
        try:
            registered_functions = tuple(functions)
        except TypeError as error:
            raise TypeError(
                "functions must be an iterable of Python functions"
            ) from error
        functions_by_name: dict[str, Callable[..., object]] = {}
        for function in registered_functions:
            name = _function_name(function)
            if name in functions_by_name:
                raise DuplicateNodeError(f"Duplicate node name '{name}'.")
            functions_by_name[name] = function

        registered_names = frozenset(functions_by_name)
        nodes = tuple(
            sorted(
                (
                    Node.from_function(function, registered_names)
                    for function in registered_functions
                ),
                key=lambda node: node.name,
            )
        )
        nodes_by_name: Mapping[str, Node] = MappingProxyType(
            {node.name: node for node in nodes}
        )

        children_lists: dict[str, list[str]] = {name: [] for name in registered_names}
        for node in nodes:
            for dependency in node.dependencies:
                children_lists[dependency].append(node.name)
        children: Mapping[str, tuple[str, ...]] = MappingProxyType(
            {
                name: tuple(sorted(child_names))
                for name, child_names in children_lists.items()
            }
        )

        graph = {node.name: node.dependencies for node in nodes}
        sorter = TopologicalSorter(graph)
        try:
            sorter.prepare()
        except CycleError as error:
            cycle = error.args[1] if len(error.args) > 1 else ()
            if isinstance(cycle, (tuple, list)):
                cycle_text = " -> ".join(str(name) for name in cycle)
            else:
                cycle_text = str(cycle)
            raise CircularDependencyError(
                f"Circular dependency detected: {cycle_text}"
            ) from error

        levels: list[tuple[str, ...]] = []
        while sorter.is_active():
            ready = tuple(sorted(sorter.get_ready()))
            if not ready:
                raise CircularDependencyError(
                    "Circular dependency detected in the registered graph."
                )
            levels.append(ready)
            sorter.done(*ready)

        all_external_inputs = {
            input_name for node in nodes for input_name in node.external_inputs
        }
        required_external_inputs = {
            input_name for node in nodes for input_name in node.required_inputs
        }
        optional_external_inputs = {
            input_name for node in nodes for input_name in node.optional_inputs
        } - required_external_inputs

        object.__setattr__(self, "_nodes", nodes)
        object.__setattr__(self, "_nodes_by_name", nodes_by_name)
        object.__setattr__(self, "_children", children)
        object.__setattr__(self, "_levels", tuple(levels))
        object.__setattr__(self, "_external_inputs", tuple(sorted(all_external_inputs)))
        object.__setattr__(
            self,
            "_required_external_inputs",
            tuple(sorted(required_external_inputs)),
        )
        object.__setattr__(
            self,
            "_optional_external_inputs",
            tuple(sorted(optional_external_inputs)),
        )

    @property
    def nodes(self) -> tuple[Node, ...]:
        """Return nodes in stable name order."""
        return self._nodes

    @property
    def node_names(self) -> tuple[str, ...]:
        """Return registered node names in stable order."""
        return tuple(node.name for node in self._nodes)

    @property
    def topological_levels(self) -> tuple[tuple[str, ...], ...]:
        """Return ready-node generations in deterministic alphabetical order."""
        return self._levels

    @property
    def topological_order(self) -> tuple[str, ...]:
        """Return nodes in deterministic topological order."""
        return tuple(name for level in self._levels for name in level)

    @property
    def external_inputs(self) -> tuple[str, ...]:
        """Return all unresolved parameter names in stable order."""
        return self._external_inputs

    @property
    def required_external_inputs(self) -> tuple[str, ...]:
        """Return unresolved inputs required by at least one registered node."""
        return self._required_external_inputs

    @property
    def optional_external_inputs(self) -> tuple[str, ...]:
        """Return defaulted unresolved inputs not required by another node."""
        return self._optional_external_inputs

    def get_node(self, name: str) -> Node:
        """Return a registered node or raise ``UnknownNodeError``."""
        try:
            return self._nodes_by_name[name]
        except KeyError as error:
            raise UnknownNodeError(f"Unknown node '{name}'.") from error

    def upstream(self, name: str) -> tuple[str, ...]:
        """Return transitive dependencies in topological order, excluding name."""
        node = self.get_node(name)
        found: set[str] = set()
        pending = list(node.dependencies)
        while pending:
            dependency = pending.pop()
            if dependency in found:
                continue
            found.add(dependency)
            pending.extend(self._nodes_by_name[dependency].dependencies)
        return tuple(
            node_name for node_name in self.topological_order if node_name in found
        )

    def downstream(self, name: str) -> tuple[str, ...]:
        """Return transitive dependents in topological order, excluding name."""
        self.get_node(name)
        found: set[str] = set()
        pending = list(self._children[name])
        while pending:
            child = pending.pop()
            if child in found:
                continue
            found.add(child)
            pending.extend(self._children[child])
        return tuple(
            node_name for node_name in self.topological_order if node_name in found
        )

    def prune(self, outputs: Iterable[str]) -> DependencyGraph:
        """Return the outputs and their registered dependency closure."""
        if isinstance(outputs, (str, bytes)):
            raise TypeError("outputs must be an iterable of node names, not a string")
        try:
            output_names = tuple(outputs)
        except TypeError as error:
            raise TypeError("outputs must be an iterable of node names") from error

        if any(not isinstance(name, str) for name in output_names):
            raise TypeError("output names must be strings")
        requested = set(output_names)
        unknown = sorted(requested.difference(self._nodes_by_name))
        if unknown:
            names = ", ".join(repr(name) for name in unknown)
            raise UnknownOutputError(f"Unknown output(s): {names}.")

        selected = set(requested)
        pending = list(requested)
        while pending:
            node = self._nodes_by_name[pending.pop()]
            for dependency in node.dependencies:
                if dependency not in selected:
                    selected.add(dependency)
                    pending.append(dependency)

        return DependencyGraph(
            self._nodes_by_name[name].function for name in sorted(selected)
        )

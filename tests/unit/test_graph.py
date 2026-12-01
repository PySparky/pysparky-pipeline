from dataclasses import FrozenInstanceError

import pytest

from pysparky_pipeline.errors import (
    CircularDependencyError,
    DuplicateNodeError,
    UnknownNodeError,
    UnknownOutputError,
)
from pysparky_pipeline.graph import DependencyGraph


def test_graph_resolves_registered_parameters_and_external_inputs() -> None:
    def source(seed: int) -> int:
        return seed

    def derived(source: int, *, adjustment: int = 1) -> int:
        return source + adjustment

    graph = DependencyGraph([derived, source])

    assert graph.get_node("derived").dependencies == ("source",)
    assert graph.get_node("derived").external_inputs == ("adjustment",)
    assert graph.external_inputs == ("adjustment", "seed")
    assert graph.required_external_inputs == ("seed",)
    assert graph.optional_external_inputs == ("adjustment",)


def test_registered_dependency_takes_precedence_over_a_default() -> None:
    def source() -> int:
        return 3

    def derived(source: int = 10) -> int:
        return source

    graph = DependencyGraph([derived, source])

    assert graph.get_node("derived").dependencies == ("source",)
    assert graph.get_node("derived").external_inputs == ()
    assert graph.get_node("derived").defaulted_parameters == ("source",)


def test_topological_levels_are_stable_and_independent_of_registration_order() -> None:
    def zebra(seed: int) -> int:
        return seed

    def alpha(seed: int) -> int:
        return seed

    def joined(alpha: int, zebra: int) -> int:
        return alpha + zebra

    def final(joined: int) -> int:
        return joined

    first = DependencyGraph([final, joined, zebra, alpha])
    second = DependencyGraph([alpha, zebra, joined, final])
    expected_levels = (("alpha", "zebra"), ("joined",), ("final",))

    assert first.topological_levels == expected_levels
    assert second.topological_levels == expected_levels
    assert first.topological_order == second.topological_order
    assert first.node_names == ("alpha", "final", "joined", "zebra")


def test_cycle_fails_during_graph_construction() -> None:
    def first(second: int) -> int:
        return second

    def second(first: int) -> int:
        return first

    with pytest.raises(CircularDependencyError, match="Circular dependency detected"):
        DependencyGraph([first, second])


def test_self_dependency_is_a_cycle() -> None:
    def loop(loop: int) -> int:
        return loop

    with pytest.raises(CircularDependencyError, match="loop"):
        DependencyGraph([loop])


def test_duplicate_node_names_are_rejected() -> None:
    def first() -> int:
        return 1

    def second() -> int:
        return 2

    second.__name__ = "first"
    with pytest.raises(DuplicateNodeError, match="Duplicate node name 'first'"):
        DependencyGraph([first, second])


def test_prune_keeps_only_outputs_and_transitive_dependencies() -> None:
    def raw(seed: int) -> int:
        return seed

    def normalized(raw: int) -> int:
        return raw

    def requested(normalized: int) -> int:
        return normalized

    def sibling(normalized: int) -> int:
        return normalized

    def unrelated(other: int) -> int:
        return other

    graph = DependencyGraph([sibling, unrelated, requested, raw, normalized])
    pruned = graph.prune(["requested"])

    assert pruned.node_names == ("normalized", "raw", "requested")
    assert pruned.topological_order == ("raw", "normalized", "requested")
    assert pruned.external_inputs == ("seed",)


def test_prune_accepts_multiple_outputs_and_empty_selection() -> None:
    def left(source: int) -> int:
        return source

    def right(source: int) -> int:
        return source

    graph = DependencyGraph([right, left])

    assert graph.prune(["right", "left"]).node_names == ("left", "right")
    assert graph.prune([]).node_names == ()


def test_prune_rejects_unknown_or_invalid_outputs() -> None:
    def source() -> int:
        return 1

    graph = DependencyGraph([source])
    with pytest.raises(UnknownOutputError, match="missing"):
        graph.prune(["missing"])
    with pytest.raises(TypeError, match="not a string"):
        graph.prune("source")
    with pytest.raises(TypeError, match="must be strings"):
        graph.prune([1])  # type: ignore[list-item]


def test_upstream_and_downstream_use_topological_order() -> None:
    def base(seed: int) -> int:
        return seed

    def left(base: int) -> int:
        return base

    def right(base: int) -> int:
        return base

    def result(left: int, right: int) -> int:
        return left + right

    graph = DependencyGraph([result, right, base, left])

    assert graph.upstream("result") == ("base", "left", "right")
    assert graph.downstream("base") == ("left", "right", "result")
    with pytest.raises(UnknownNodeError, match="unknown"):
        graph.upstream("unknown")


def test_graph_construction_and_inspection_do_not_invoke_functions() -> None:
    called: list[bool] = []

    def source() -> int:
        called.append(True)
        return 1

    graph = DependencyGraph([source])
    _ = graph.topological_order
    _ = graph.prune(["source"])
    _ = graph.upstream("source")
    _ = graph.downstream("source")

    assert called == []


def test_empty_graph_and_graph_metadata_are_immutable() -> None:
    graph = DependencyGraph()

    assert graph.nodes == ()
    assert graph.topological_levels == ()
    assert graph.topological_order == ()
    with pytest.raises(FrozenInstanceError):
        graph._levels = (("changed",),)  # type: ignore[misc]

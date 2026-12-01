from dataclasses import FrozenInstanceError

import pytest

from pysparky_pipeline.errors import InvalidSignatureError
from pysparky_pipeline.node import Node


def positional_only(value: int, /) -> int:
    return value


def variadic_positional(*values: int) -> tuple[int, ...]:
    return values


def variadic_keyword(**values: int) -> dict[str, int]:
    return values


def test_node_inspects_positional_and_keyword_only_parameters() -> None:
    def transform(source: object, *, scale: int = 2) -> object:
        return source, scale

    node = Node.from_function(transform, {"transform", "source"})

    assert node.name == "transform"
    assert node.parameters == ("source", "scale")
    assert node.dependencies == ("source",)
    assert node.external_inputs == ("scale",)
    assert node.required_inputs == ()
    assert node.optional_inputs == ("scale",)
    assert node.defaulted_parameters == ("scale",)


def test_node_marks_unregistered_required_and_defaulted_inputs() -> None:
    def transform(required: str, optional: str = "default") -> str:
        return required + optional

    node = Node.from_function(transform, {"transform"})

    assert node.external_inputs == ("required", "optional")
    assert node.required_inputs == ("required",)
    assert node.optional_inputs == ("optional",)
    assert node.defaulted_parameters == ("optional",)


@pytest.mark.parametrize(
    ("function", "message"),
    [
        (positional_only, "positional-only"),
        (variadic_positional, "variadic positional"),
        (variadic_keyword, "variadic keyword"),
    ],
)
def test_node_rejects_unsupported_signatures(function, message: str) -> None:
    with pytest.raises(InvalidSignatureError, match=message):
        Node.from_function(function, {function.__name__})


def test_node_rejects_callables_without_identifier_names() -> None:
    with pytest.raises(InvalidSignatureError, match="valid identifier"):
        Node.from_function(lambda value: value, {"<lambda>"})


def test_node_rejects_callable_objects_without_invoking_them() -> None:
    called: list[bool] = []

    class CallableNode:
        __name__ = "callable_node"

        def __call__(self) -> int:
            called.append(True)
            return 1

    with pytest.raises(InvalidSignatureError, match="ordinary Python functions"):
        Node.from_function(CallableNode(), {"callable_node"})  # type: ignore[arg-type]
    assert called == []


def test_node_metadata_is_immutable() -> None:
    def source() -> int:
        return 1

    node = Node.from_function(source, {"source"})
    with pytest.raises(FrozenInstanceError):
        node.name = "changed"  # type: ignore[misc]

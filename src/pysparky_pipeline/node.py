"""Immutable metadata for a function registered in a dependency graph."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Collection
from dataclasses import dataclass, field

from pysparky_pipeline.errors import InvalidSignatureError


def _function_name(function: object) -> str:
    if not inspect.isfunction(function):
        raise InvalidSignatureError(
            "Registered nodes must be ordinary Python functions."
        )

    name = getattr(function, "__name__", None)
    if not isinstance(name, str) or not name.isidentifier():
        raise InvalidSignatureError(
            "Registered callables must have a valid identifier as __name__."
        )
    return name


@dataclass(frozen=True, slots=True)
class Node:
    """A callable and its resolved function-parameter metadata.

    The node metadata is immutable. The callable itself remains the original
    caller-owned object and is never invoked during graph construction.
    """

    name: str
    function: Callable[..., object] = field(repr=False, compare=False)
    parameters: tuple[str, ...]
    dependencies: tuple[str, ...]
    external_inputs: tuple[str, ...]
    required_inputs: tuple[str, ...]
    optional_inputs: tuple[str, ...]
    defaulted_parameters: tuple[str, ...]

    @classmethod
    def from_function(
        cls,
        function: Callable[..., object],
        registered_names: Collection[str],
    ) -> Node:
        """Inspect a callable and split parameters into dependencies/inputs."""
        name = _function_name(function)
        try:
            signature = inspect.signature(function)
        except (TypeError, ValueError) as error:
            raise InvalidSignatureError(
                f"Cannot inspect the signature for node '{name}'."
            ) from error

        parameters = tuple(signature.parameters.values())
        for parameter in parameters:
            if parameter.kind is inspect.Parameter.POSITIONAL_ONLY:
                raise InvalidSignatureError(
                    f"Node '{name}' has unsupported positional-only parameter "
                    f"'{parameter.name}'."
                )
            if parameter.kind is inspect.Parameter.VAR_POSITIONAL:
                raise InvalidSignatureError(
                    f"Node '{name}' has unsupported variadic positional "
                    f"parameter '*{parameter.name}'."
                )
            if parameter.kind is inspect.Parameter.VAR_KEYWORD:
                raise InvalidSignatureError(
                    f"Node '{name}' has unsupported variadic keyword "
                    f"parameter '**{parameter.name}'."
                )

        dependencies = tuple(
            parameter.name
            for parameter in parameters
            if parameter.name in registered_names
        )
        external_parameters = tuple(
            parameter
            for parameter in parameters
            if parameter.name not in registered_names
        )
        external_inputs = tuple(parameter.name for parameter in external_parameters)
        required_inputs = tuple(
            parameter.name
            for parameter in external_parameters
            if parameter.default is inspect.Parameter.empty
        )
        optional_inputs = tuple(
            parameter.name
            for parameter in external_parameters
            if parameter.default is not inspect.Parameter.empty
        )
        defaulted_parameters = tuple(
            parameter.name
            for parameter in parameters
            if parameter.default is not inspect.Parameter.empty
        )

        return cls(
            name=name,
            function=function,
            parameters=tuple(parameter.name for parameter in parameters),
            dependencies=dependencies,
            external_inputs=external_inputs,
            required_inputs=required_inputs,
            optional_inputs=optional_inputs,
            defaulted_parameters=defaulted_parameters,
        )

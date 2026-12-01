"""Declarative pipelines built from native PySpark expressions."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from pysparky_pipeline.errors import (
    CircularDependencyError,
    ColumnConflictError,
    DuplicateNodeError,
    DuplicateOutputError,
    InvalidExecutionInputError,
    InvalidNodeOutputError,
    InvalidSignatureError,
    MissingDependencyError,
    NodeExecutionError,
    PipelineError,
    UnknownNodeError,
    UnknownOutputError,
)

if TYPE_CHECKING:
    from pysparky_pipeline.column import ColumnPipeline

__all__ = (
    "CircularDependencyError",
    "ColumnConflictError",
    "ColumnPipeline",
    "DataFramePipeline",
    "DuplicateNodeError",
    "DuplicateOutputError",
    "InvalidExecutionInputError",
    "InvalidNodeOutputError",
    "InvalidSignatureError",
    "MissingDependencyError",
    "NodeExecutionError",
    "PipelineError",
    "UnknownNodeError",
    "UnknownOutputError",
)


def __getattr__(name: str) -> Any:
    if name == "ColumnPipeline":
        from pysparky_pipeline.column import ColumnPipeline

        return ColumnPipeline
    if name == "DataFramePipeline":
        from pysparky_pipeline.dataframe import DataFramePipeline

        return DataFramePipeline
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))

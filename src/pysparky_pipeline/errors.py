"""Errors raised while constructing and inspecting pipeline graphs."""


class PipelineError(Exception):
    """Base class for errors raised by PySparky Pipeline."""


class DuplicateNodeError(PipelineError):
    """Raised when registered functions have the same node name."""


class InvalidSignatureError(PipelineError):
    """Raised when a registered function has an unsupported signature."""


class CircularDependencyError(PipelineError):
    """Raised when registered nodes contain a dependency cycle."""


class UnknownNodeError(PipelineError):
    """Raised when a graph operation names a node that is not registered."""


class UnknownOutputError(UnknownNodeError):
    """Raised when a requested graph output is not registered."""


class MissingDependencyError(PipelineError):
    """Raised when a required external input column is missing."""


class InvalidNodeOutputError(PipelineError):
    """Raised when a node returns an object of the wrong type."""


class ColumnConflictError(PipelineError):
    """Raised when a source, dependency, or output column name is ambiguous."""


class NodeExecutionError(PipelineError):
    """Raised when a node function fails while building its expression."""

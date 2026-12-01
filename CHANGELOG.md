# Changelog

All notable changes to PySparky Pipeline will be recorded here.

## Unreleased

- Establish an independently installable MIT package foundation and CI.
- Add an immutable shared graph with signature validation, deterministic
  dependency levels, traversal, and output pruning.
- Add `ColumnPipeline` with lazy `withColumns` generation and output pruning.
- Add `DataFramePipeline` with selected execution, validated external inputs,
  default handling, shared upstream object reuse, and chained node errors.
- Add metadata-only pipeline inspection, declared lineage, deterministic
  versioned JSON, and Mermaid exports.

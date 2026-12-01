# Repository instructions

Read `README.md`, `handoff.md`, `docs/implementation-plan.md`, and the root
workspace handoff before implementation. The handoff describes product intent;
the implementation plan records the current ecosystem decisions and backlog
status.

## Shared project tracking

Use the single organization-level GitHub Project **PySparky development** for
planned work across all PySparky repositories. Keep issues in their owning
repositories, add active work to the shared project, and do not create another
organization, repository, team, or local Kanban board. Follow the
[organization project-tracking policy](https://github.com/PySparky/.github/blob/main/CONTRIBUTING.md#project-tracking-and-recovery).
For substantial work, use a private workspace `TASK.md` checklist; do not
create remote issues for temporary steps.

- Keep this package independent of PySparky core and Data Quality.
- Use Python 3.10+, MIT for original work, mise for pinned tools, and uv for
  project environments, dependencies, builds, and lockfiles.
- Keep PySpark optional; do not add mandatory third-party runtime dependencies.
- Build one shared semantic dependency graph. Use Python `graphlib` and public
  PySpark APIs; do not build a Spark scheduler or add private JVM integration.
- Do not monkey-patch Spark classes, create a session on import, trigger hidden
  actions, cache data automatically, or execute functions during inspection.
- Keep the remote README image excluded from MIT until its provenance is
  confirmed. Record third-party source and license scope before reuse.
- Do not publish a package or create a release tag until PyPI ownership, name
  availability, and authorized publishing access are verified.
- Use topic branches, preserve unrelated work, and run the project checks
  before committing.

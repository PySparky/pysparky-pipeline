# Release readiness checklist

This checklist records what must be true before a normal PyPI release. The
repository's release-validation workflow validates source, wheel, sdist, and
the installed wheel; it does not upload artifacts.

## Before creating a version tag

- Verify that the PyPI project name is owned or controlled by PySparky and that
  the authorized trusted publisher is configured. The public organization page
  alone does not prove either fact.
- Confirm the release version and update package metadata and lock state as
  needed. Do not publish an untested version or create a tag to reserve a name.
- Run the supported source-test matrix and the clean installed-wheel Spark
  smoke check.
- Build the wheel and source distribution; run the source/wheel/sdist MIT
  consistency check and verify that generated metadata contains the expected
  project name, version, Python requirement, and MIT license expression.
- Review the README, API docs, migration and compatibility statements, changelog,
  and release checklist for consistency with the actual API and tested tuples.
- Record artifact names and SHA256 hashes in private release state after the
  final verified build.
- Confirm no excluded image or third-party material has entered the MIT scope
  without provenance and rights review.

## Tag and publication boundary

A `vX.Y.Z` tag triggers release validation only. That workflow runs tests,
builds distributions, and validates licensing; it does not publish to PyPI.
Publishing remains gated until PySparky ownership and authorized publisher
access are verified. Do not infer permission from the visible PyPI
organization page or from package metadata.

The current metadata version is `0.1.0`, and no PySparky Pipeline package has
been published. No release tag should be created until the ownership and
trusted-publishing gate is resolved.

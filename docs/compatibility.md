# Compatibility

The package metadata requires Python 3.10 or newer. The following exact
runtime tuples are exercised by the repository's pinned GitHub Actions matrix:

| Python | Java | PySpark | Verification |
| --- | --- | --- | --- |
| CPython 3.10.22 | Temurin 17.0.21.1+2 | 3.5.8 | Package workflow source tests |
| CPython 3.11.18 | Temurin 17.0.21.1+2 | 3.5.8 | Package workflow source tests and installed-wheel smoke |

The installed-wheel job runs the 3.11.18 tuple in a fresh uv environment,
installs PySpark as a host runtime, and checks both pipeline APIs against local
Spark. The source test matrix covers both rows above. Spark 3.3, Spark 4.x,
other Python releases, alternate Java distributions, and Spark Connect remain
untested by this project.

The base distribution has no mandatory runtime dependencies. Applications
using managed Spark can provide their tested Spark runtime; the optional
`spark` extra is pinned to PySpark 3.5.8 for local development. See
[`dataframe-pipeline.md`](dataframe-pipeline.md) and
[`column-pipeline.md`](column-pipeline.md) for the runtime boundary.

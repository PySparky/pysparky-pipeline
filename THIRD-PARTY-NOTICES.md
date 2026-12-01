# Third-party notices

## Externally hosted README image

README.md references an image at https://github.com/user-attachments/assets/499c51b3-24f0-4435-a06b-a2bf9066dd09. The image is hosted outside this repository. Its source and license are unverified, so it is excluded from the MIT license scope pending provenance confirmation.

## Referenced projects

The handoff names Apache Hamilton, Pipefunc, Apache Spark, Python graphlib, and other projects as architectural references. No third-party implementation source or assets are included in the current specification text.

## Optional PySpark dependency

The `spark` extra currently pins PySpark 3.5.8, the tested local Spark runtime.
Widen this constraint only after additional compatibility tuples pass CI.
PySpark is an external dependency; its source and artifacts are not copied or
bundled in this repository. The Apache Spark repository identifies the project
under Apache License 2.0 and lists subcomponents with their own license terms:
<https://github.com/apache/spark/blob/master/LICENSE>. Review the notices
distributed with the selected PySpark release for its complete dependency
scope.

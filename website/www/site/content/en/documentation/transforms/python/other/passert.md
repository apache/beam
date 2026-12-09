---
title: "PAssert"
---
<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->
# PAssert

{{< localstorage language language-py >}}

{{< button-pydoc path="apache_beam.testing.util" class="assert_that" >}}

The Python SDK has no `PAssert` class. To check the contents of a `PCollection`,
use `assert_that` from `apache_beam.testing.util`.
If the contents do not match, the pipeline fails when it runs.

## Examples

In the following example, we create a pipeline with a `PCollection` of plants and convert each name to uppercase.
Then, we use `assert_that` with `equal_to` to check that the result has the expected elements, in any order.

{{< playground height="700px" >}}
{{< playground_snippet language="py" path="SDK_PYTHON_AssertThat" show="passert" >}}
{{< /playground >}}

## Related transforms

* [Create](/documentation/transforms/python/other/create) creates a `PCollection` from in-memory data.

{{< button-pydoc path="apache_beam.testing.util" class="assert_that" >}}

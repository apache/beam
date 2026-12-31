---
title: "View"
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
# View

{{< localstorage language language-py >}}

The Python SDK has no `View` transform. To use a `PCollection` as a side input,
wrap it with one of the functions in `beam.pvalue` and pass it as an extra argument
to `Map`, `FlatMap`, `Filter` or `ParDo`:

* `beam.pvalue.AsSingleton` for a `PCollection` with a single value.
* `beam.pvalue.AsIter` to iterate over the elements without loading all of them into memory.
* `beam.pvalue.AsList` to get the elements as a list. They must all fit into memory.
* `beam.pvalue.AsDict` for a `PCollection` of `(key, value)` pairs that fits into memory.

## Examples

### Example 1: Side input as a singleton

In this example, we pass a `PCollection` with the value `'# \n'` as a singleton.
We then use that value as the characters for the `str.strip` method.

{{< playground height="700px" >}}
{{< playground_snippet language="py" path="SDK_PYTHON_MapSideInputsSingleton" show="map_side_inputs_singleton" >}}
{{< /playground >}}

### Example 2: Side input as an iterator

{{< playground height="700px" >}}
{{< playground_snippet language="py" path="SDK_PYTHON_MapSideInputsIter" show="map_side_inputs_iter" >}}
{{< /playground >}}

### Example 3: Side input as a dictionary

{{< playground height="700px" >}}
{{< playground_snippet language="py" path="SDK_PYTHON_MapSideInputsDict" show="map_side_inputs_dict" >}}
{{< /playground >}}

## Related transforms

* [Map](/documentation/transforms/python/elementwise/map) applies a function to each element, with optional side inputs.
* [FlatMap](/documentation/transforms/python/elementwise/flatmap) applies a function that returns zero or more elements, with optional side inputs.
* [Filter](/documentation/transforms/python/elementwise/filter) keeps the elements that satisfy a condition, with optional side inputs.

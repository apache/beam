---
title: "WithKeys"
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

# WithKeys

{{< localstorage language language-py >}}

{{< button-pydoc path="apache_beam.transforms.util" class="WithKeys" >}}

Takes a collection of elements and returns a collection of key-value pairs.
The key is either a constant or computed from each element.

## Examples

In the following examples, we create a pipeline with a `PCollection` of plants.
Then, we apply `WithKeys` to pair each plant with a key.

### Example 1: WithKeys with a constant key

If you pass a value that is not callable, every element gets that value as its key.

{{< playground height="700px" >}}
{{< playground_snippet language="py" path="SDK_PYTHON_WithKeysConstant" show="withkeys_constant" >}}
{{< /playground >}}

### Example 2: WithKeys with a lambda function

If you pass a function, `WithKeys` calls it on each element and uses the result as the key.

{{< playground height="700px" >}}
{{< playground_snippet language="py" path="SDK_PYTHON_WithKeysLambda" show="withkeys_lambda" >}}
{{< /playground >}}

## Related transforms

* [Keys](/documentation/transforms/python/elementwise/keys) for extracting the key of each component.
* [Values](/documentation/transforms/python/elementwise/values) for extracting the value of each element.
* [KvSwap](/documentation/transforms/python/elementwise/kvswap) swaps the key and value of each element.

{{< button-pydoc path="apache_beam.transforms.util" class="WithKeys" >}}

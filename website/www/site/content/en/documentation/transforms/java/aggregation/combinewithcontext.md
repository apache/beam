---
title: "CombineWithContext"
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
# CombineWithContext
<table align="left">
    <a target="_blank" class="button"
        href="https://beam.apache.org/releases/javadoc/current/index.html?org/apache/beam/sdk/transforms/CombineWithContext.html">
      <img src="/images/logos/sdks/java.png" width="20px" height="20px"
           alt="Javadoc" />
     Javadoc
    </a>
</table>
<br><br>

A class of transforms that contains combine functions that have access to `PipelineOptions` and side inputs through `CombineWithContext.Context`.

## Examples
Use a `CombineFnWithContext` to sum numbers greater than or equal to a minimum
threshold supplied as a singleton side input. Register the view with
`withSideInputs` so that the combine function can access the threshold using
`Context.sideInput`. The numbers 100, 500, 800, and 200 with a threshold of 300
produce a sum of 1300. Using `withoutDefaults` means an empty input produces
no output.

{{< playground height="700px" >}}
{{< playground_snippet language="java" path="SDK_JAVA_CombineWithContext" show="main_section" >}}
{{< /playground >}}

## Related transforms
* [Combine](/documentation/transforms/java/aggregation/combine)
  for combining all values associated with a key to a single result

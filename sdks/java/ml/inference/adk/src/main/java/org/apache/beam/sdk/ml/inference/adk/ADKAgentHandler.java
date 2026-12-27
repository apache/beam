/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.ml.inference.adk;

import java.util.List;
import org.apache.beam.sdk.ml.inference.remote.BaseModelHandler;
import org.apache.beam.sdk.ml.inference.remote.PredictionResult;

public class ADKAgentHandler
    implements BaseModelHandler<ADKAgentParameters, ADKAgentInput, ADKAgentResponse> {

  public ADKAgentHandler() {}

  @Override
  public void createClient(ADKAgentParameters parameters) {
    throw new UnsupportedOperationException("ADKAgentHandler.createClient is not yet implemented");
  }

  @Override
  public Iterable<PredictionResult<ADKAgentInput, ADKAgentResponse>> request(
      List<ADKAgentInput> input) {
    throw new UnsupportedOperationException("ADKAgentHandler.request is not yet implemented");
  }
}

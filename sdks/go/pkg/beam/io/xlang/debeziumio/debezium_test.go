// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package debeziumio

import "testing"

func TestFullMetadata(t *testing.T) {
	dc := debeziumConfig{readSchema: &readFromDebeziumSchema{}}
	if dc.readSchema.FullMetadata != nil {
		t.Fatalf("FullMetadata = %v by default, want nil", *dc.readSchema.FullMetadata)
	}
	FullMetadata()(&dc)
	if got := dc.readSchema.FullMetadata; got == nil || !*got {
		t.Errorf("FullMetadata() set FullMetadata = %v, want true", got)
	}
}

func TestSchemaChangeEvents(t *testing.T) {
	dc := debeziumConfig{readSchema: &readFromDebeziumSchema{}}
	if dc.readSchema.SchemaChangeEvents != nil {
		t.Fatalf("SchemaChangeEvents = %v by default, want nil", *dc.readSchema.SchemaChangeEvents)
	}
	SchemaChangeEvents()(&dc)
	if got := dc.readSchema.SchemaChangeEvents; got == nil || !*got {
		t.Errorf("SchemaChangeEvents() set SchemaChangeEvents = %v, want true", got)
	}
}

func TestHeartbeatEvents(t *testing.T) {
	dc := debeziumConfig{readSchema: &readFromDebeziumSchema{}}
	if dc.readSchema.HeartbeatEvents != nil {
		t.Fatalf("HeartbeatEvents = %v by default, want nil", *dc.readSchema.HeartbeatEvents)
	}
	HeartbeatEvents()(&dc)
	if got := dc.readSchema.HeartbeatEvents; got == nil || !*got {
		t.Errorf("HeartbeatEvents() set HeartbeatEvents = %v, want true", got)
	}
}

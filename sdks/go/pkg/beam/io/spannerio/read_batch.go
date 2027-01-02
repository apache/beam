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

package spannerio

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"cloud.google.com/go/spanner"
	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/register"
)

func init() {
	register.DoFn3x1[context.Context, partitionedRead, func(beam.X), error]((*readBatchFn)(nil))
	register.Emitter1[beam.X]()
	// The Spanner types held by partitionedRead have no exported fields, so the
	// default coder would silently drop their contents.
	beam.RegisterCoder(reflect.TypeOf(partitionedRead{}), encodePartitionedRead, decodePartitionedRead)
}

type readBatchFn struct {
	spannerFn
	Type    beam.EncodedType
	Options queryOptions
}

func newReadBatchFn(db string, t reflect.Type, options queryOptions) *readBatchFn {
	return &readBatchFn{
		spannerFn: newSpannerFn(db),
		Type:      beam.EncodedType{T: t},
		Options:   options,
	}
}

func readBatch(s beam.Scope, db string, query string, t reflect.Type, options queryOptions) beam.PCollection {
	partitions := generatePartitions(s, db, query, t, options)

	s = s.Scope("spannerio.ReadBatch")

	// Redistribute so that partitions can be read in parallel.
	return beam.ParDo(
		s,
		newReadBatchFn(db, t, options),
		beam.Reshuffle(s, partitions),
		beam.TypeDefinition{Var: beam.XType, T: t},
	)
}

func (f *readBatchFn) Setup(ctx context.Context) error {
	return f.spannerFn.Setup(ctx)
}

func (f *readBatchFn) Teardown() {
	f.spannerFn.Teardown()
}

func (f *readBatchFn) ProcessElement(ctx context.Context, read partitionedRead, emit func(beam.X)) error {
	txn := f.client.BatchReadOnlyTransactionFromID(read.BatchTransactionId)

	return txn.Execute(ctx, read.Partition).Do(func(row *spanner.Row) error {
		val := reflect.New(f.Type.T).Interface() // val : *T

		if err := row.ToStruct(val); err != nil {
			return err
		}

		emit(reflect.ValueOf(val).Elem().Interface()) // emit(*val)
		return nil
	})
}

// partitionedRead holds relevant partition information to support partitioned reading from Spanner.
type partitionedRead struct {
	BatchTransactionId spanner.BatchReadOnlyTransactionID // The Spanner Batch Transaction Id
	Partition          *spanner.Partition                 // The Spanner Partition to read from
}

// newPartitionedRead constructs a new PartitionedRead.
func newPartitionedRead(batchTransactionId spanner.BatchReadOnlyTransactionID, partition *spanner.Partition) partitionedRead {
	return partitionedRead{
		BatchTransactionId: batchTransactionId,
		Partition:          partition,
	}
}

// encodedPartitionedRead is the wire form of partitionedRead.
type encodedPartitionedRead struct {
	BatchTransactionId []byte `json:"batchTransactionId"`
	Partition          []byte `json:"partition"`
}

func encodePartitionedRead(read partitionedRead) ([]byte, error) {
	tid, err := read.BatchTransactionId.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("failed to encode Spanner batch transaction id: %w", err)
	}

	partition, err := read.Partition.MarshalBinary()
	if err != nil {
		return nil, fmt.Errorf("failed to encode Spanner partition: %w", err)
	}

	return json.Marshal(encodedPartitionedRead{BatchTransactionId: tid, Partition: partition})
}

func decodePartitionedRead(data []byte) (partitionedRead, error) {
	var encoded encodedPartitionedRead
	if err := json.Unmarshal(data, &encoded); err != nil {
		return partitionedRead{}, fmt.Errorf("failed to decode partitioned read: %w", err)
	}

	read := partitionedRead{Partition: &spanner.Partition{}}
	if err := read.BatchTransactionId.UnmarshalBinary(encoded.BatchTransactionId); err != nil {
		return partitionedRead{}, fmt.Errorf("failed to decode Spanner batch transaction id: %w", err)
	}
	if err := read.Partition.UnmarshalBinary(encoded.Partition); err != nil {
		return partitionedRead{}, fmt.Errorf("failed to decode Spanner partition: %w", err)
	}

	return read, nil
}

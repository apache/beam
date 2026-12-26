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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
)

const (
	defaultBatching = true
)

// QueryOptionFn is a function that can be passed to Read or Query to configure options for reading or querying spanner.
type QueryOptionFn func(*queryOptions) error

// queryOptions represents additional options for executing a query.
type queryOptions struct {
	Batching       bool                   `json:"batching"`       // Batched reading, default is true.
	MaxPartitions  int64                  `json:"maxPartitions"`  // Maximum partitions
	TimestampBound spanner.TimestampBound `json:"timestampBound"` // The TimestampBound to use for batched reading
}

// spanner.TimestampBound has no exported fields, so encoding/json writes it as
// an empty object. queryOptions is serialized as part of a DoFn, so it encodes
// the bound as text to keep it from being silently replaced by a strong read.

// encodedQueryOptions is the serialized form of queryOptions.
type encodedQueryOptions struct {
	Batching       bool   `json:"batching"`
	MaxPartitions  int64  `json:"maxPartitions"`
	TimestampBound string `json:"timestampBound"`
}

// MarshalJSON implements json.Marshaler.
func (o queryOptions) MarshalJSON() ([]byte, error) {
	return json.Marshal(encodedQueryOptions{
		Batching:       o.Batching,
		MaxPartitions:  o.MaxPartitions,
		TimestampBound: o.TimestampBound.String(),
	})
}

// UnmarshalJSON implements json.Unmarshaler.
func (o *queryOptions) UnmarshalJSON(data []byte) error {
	var encoded encodedQueryOptions
	if err := json.Unmarshal(data, &encoded); err != nil {
		return err
	}

	bound, err := parseTimestampBound(encoded.TimestampBound)
	if err != nil {
		return err
	}

	*o = queryOptions{
		Batching:       encoded.Batching,
		MaxPartitions:  encoded.MaxPartitions,
		TimestampBound: bound,
	}
	return nil
}

// parseTimestampBound parses the output of spanner.TimestampBound.String, which
// is the only way the client exposes the contents of a bound.
func parseTimestampBound(s string) (spanner.TimestampBound, error) {
	var none spanner.TimestampBound
	if s == spanner.StrongRead().String() {
		return spanner.StrongRead(), nil
	}

	mode, value, found := strings.Cut(strings.TrimSuffix(strings.TrimPrefix(s, "("), ")"), ": ")
	if !found {
		return none, fmt.Errorf("unknown timestamp bound %q", s)
	}

	switch mode {
	case "exactStaleness", "maxStaleness":
		d, err := time.ParseDuration(value)
		if err != nil {
			return none, fmt.Errorf("invalid timestamp bound %q: %w", s, err)
		}
		if mode == "exactStaleness" {
			return spanner.ExactStaleness(d), nil
		}
		return spanner.MaxStaleness(d), nil
	case "readTimestamp", "minReadTimestamp":
		// The value is in the format of time.Time.String. Only the date, time and
		// numeric offset are needed to identify the instant.
		fields := strings.Fields(value)
		if len(fields) < 3 {
			return none, fmt.Errorf("invalid timestamp bound %q", s)
		}
		t, err := time.Parse("2006-01-02 15:04:05.999999999 -0700", strings.Join(fields[:3], " "))
		if err != nil {
			return none, fmt.Errorf("invalid timestamp bound %q: %w", s, err)
		}
		if mode == "readTimestamp" {
			return spanner.ReadTimestamp(t), nil
		}
		return spanner.MinReadTimestamp(t), nil
	default:
		return none, fmt.Errorf("unknown timestamp bound %q", s)
	}
}

func newQueryOptions(options ...QueryOptionFn) queryOptions {
	opts := queryOptions{
		Batching: defaultBatching,
	}

	for _, opt := range options {
		if err := opt(&opts); err != nil {
			panic(fmt.Sprintf("spannerio.Query: invalid option: %v", err))
		}
	}

	return opts
}

// WithBatching sets whether we will use a batched reader. Batching is set to true by default, disable it when the
// underlying query is not root-partitionable.
func WithBatching(batching bool) QueryOptionFn {
	return func(opts *queryOptions) error {
		opts.Batching = batching
		return nil
	}
}

// WithMaxPartitions sets the maximum number of Partitions to split the query into when batched reading.
func WithMaxPartitions(maxPartitions int64) QueryOptionFn {
	return func(opts *queryOptions) error {
		if maxPartitions <= 0 {
			return errors.New("max partitions must be greater than 0")
		}

		opts.MaxPartitions = maxPartitions
		return nil
	}
}

// WithTimestampBound sets the TimestampBound to use when doing batched reads.
func WithTimestampBound(timestampBound spanner.TimestampBound) QueryOptionFn {
	return func(opts *queryOptions) error {
		opts.TimestampBound = timestampBound
		return nil
	}
}

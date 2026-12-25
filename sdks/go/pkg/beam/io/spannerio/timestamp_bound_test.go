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
	"net"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/ptest"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// boundServer is a fake Spanner that records the options of the transaction
// used to partition a query.
type boundServer struct {
	spannerpb.UnimplementedSpannerServer
	options chan *spannerpb.TransactionOptions_ReadOnly
}

func (s *boundServer) CreateSession(context.Context, *spannerpb.CreateSessionRequest) (*spannerpb.Session, error) {
	return &spannerpb.Session{
		Name:        "projects/fake-proj/instances/fake-instance/databases/fake-db/sessions/fake-session",
		Multiplexed: true,
		CreateTime:  timestamppb.Now(),
	}, nil
}

func (s *boundServer) BeginTransaction(_ context.Context, req *spannerpb.BeginTransactionRequest) (*spannerpb.Transaction, error) {
	// The client also begins read-write transactions while creating sessions.
	if ro := req.GetOptions().GetReadOnly(); ro != nil {
		s.options <- ro
	}
	return &spannerpb.Transaction{Id: []byte("fake-transaction"), ReadTimestamp: timestamppb.Now()}, nil
}

func (s *boundServer) PartitionQuery(context.Context, *spannerpb.PartitionQueryRequest) (*spannerpb.PartitionResponse, error) {
	return &spannerpb.PartitionResponse{}, nil
}

func TestGeneratePartitionsUsesTimestampBound(t *testing.T) {
	lis, err := net.Listen("tcp", spannerHost)
	if err != nil {
		t.Fatalf("Listening: %v", err)
	}

	fake := &boundServer{options: make(chan *spannerpb.TransactionOptions_ReadOnly, 10)}
	srv := grpc.NewServer()
	spannerpb.RegisterSpannerServer(srv, fake)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	t.Setenv("SPANNER_EMULATOR_HOST", lis.Addr().String())

	now := time.Now()
	// Nanoseconds and an offset that is not a whole hour must survive.
	timestamp := time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.FixedZone("", 5*60*60+45*60))
	staleness := 90*time.Minute + time.Nanosecond

	tests := []struct {
		bound spanner.TimestampBound
		want  *spannerpb.TransactionOptions_ReadOnly
	}{
		{
			bound: spanner.StrongRead(),
			want:  &spannerpb.TransactionOptions_ReadOnly{TimestampBound: &spannerpb.TransactionOptions_ReadOnly_Strong{Strong: true}},
		},
		{
			bound: spanner.ExactStaleness(staleness),
			want:  &spannerpb.TransactionOptions_ReadOnly{TimestampBound: &spannerpb.TransactionOptions_ReadOnly_ExactStaleness{ExactStaleness: durationpb.New(staleness)}},
		},
		{
			bound: spanner.MaxStaleness(staleness),
			want:  &spannerpb.TransactionOptions_ReadOnly{TimestampBound: &spannerpb.TransactionOptions_ReadOnly_MaxStaleness{MaxStaleness: durationpb.New(staleness)}},
		},
		{
			bound: spanner.ReadTimestamp(timestamp),
			want:  &spannerpb.TransactionOptions_ReadOnly{TimestampBound: &spannerpb.TransactionOptions_ReadOnly_ReadTimestamp{ReadTimestamp: timestamppb.New(timestamp)}},
		},
		{
			bound: spanner.MinReadTimestamp(timestamp),
			want:  &spannerpb.TransactionOptions_ReadOnly{TimestampBound: &spannerpb.TransactionOptions_ReadOnly_MinReadTimestamp{MinReadTimestamp: timestamppb.New(timestamp)}},
		},
		{
			// time.Now carries a monotonic clock reading and a named zone.
			bound: spanner.ReadTimestamp(now),
			want:  &spannerpb.TransactionOptions_ReadOnly{TimestampBound: &spannerpb.TransactionOptions_ReadOnly_ReadTimestamp{ReadTimestamp: timestamppb.New(now)}},
		},
	}

	for _, test := range tests {
		t.Run(test.bound.String(), func(t *testing.T) {
			p, s := beam.NewPipelineWithRoot()
			options := newQueryOptions(WithTimestampBound(test.bound))
			generatePartitions(s, "projects/fake-proj/instances/fake-instance/databases/fake-db", "SELECT 1", nil, options)
			ptest.RunAndValidate(t, p)

			test.want.ReturnReadTimestamp = true
			if got := <-fake.options; !proto.Equal(got, test.want) {
				t.Errorf("transaction began with %v, want %v", got, test.want)
			}
		})
	}
}

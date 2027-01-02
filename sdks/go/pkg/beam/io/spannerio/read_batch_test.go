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
	"reflect"
	"testing"

	"cloud.google.com/go/spanner/apiv1/spannerpb"
	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/passert"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/ptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const partitionedQuery = "SELECT One, Two FROM Test"

// partitionServer is a fake Spanner that supports partitioned queries, which
// spannertest does not implement.
type partitionServer struct {
	spannerpb.UnimplementedSpannerServer
	// rows holds the values of column Two, keyed by partition token.
	rows map[string][]string
}

func (s *partitionServer) CreateSession(context.Context, *spannerpb.CreateSessionRequest) (*spannerpb.Session, error) {
	return &spannerpb.Session{
		Name:        "projects/fake-proj/instances/fake-instance/databases/fake-db/sessions/fake-session",
		Multiplexed: true,
		CreateTime:  timestamppb.Now(),
	}, nil
}

func (s *partitionServer) BeginTransaction(context.Context, *spannerpb.BeginTransactionRequest) (*spannerpb.Transaction, error) {
	return &spannerpb.Transaction{Id: []byte("fake-transaction"), ReadTimestamp: timestamppb.Now()}, nil
}

func (s *partitionServer) PartitionQuery(context.Context, *spannerpb.PartitionQueryRequest) (*spannerpb.PartitionResponse, error) {
	resp := &spannerpb.PartitionResponse{}
	for token := range s.rows {
		resp.Partitions = append(resp.Partitions, &spannerpb.Partition{PartitionToken: []byte(token)})
	}
	return resp, nil
}

func (s *partitionServer) ExecuteStreamingSql(req *spannerpb.ExecuteSqlRequest, stream spannerpb.Spanner_ExecuteStreamingSqlServer) error {
	values, ok := s.rows[string(req.GetPartitionToken())]
	if !ok || req.GetSql() != partitionedQuery || string(req.GetTransaction().GetId()) != "fake-transaction" {
		return status.Errorf(codes.InvalidArgument, "unexpected partition request: %v", req)
	}

	result := &spannerpb.PartialResultSet{
		Metadata: &spannerpb.ResultSetMetadata{RowType: &spannerpb.StructType{Fields: []*spannerpb.StructType_Field{
			{Name: "One", Type: &spannerpb.Type{Code: spannerpb.TypeCode_STRING}},
			{Name: "Two", Type: &spannerpb.Type{Code: spannerpb.TypeCode_INT64}},
		}}},
	}
	for _, v := range values {
		result.Values = append(result.Values, structpb.NewStringValue("one"), structpb.NewStringValue(v))
	}
	return stream.Send(result)
}

func TestQueryBatched(t *testing.T) {
	lis, err := net.Listen("tcp", spannerHost)
	if err != nil {
		t.Fatalf("Listening: %v", err)
	}

	srv := grpc.NewServer()
	spannerpb.RegisterSpannerServer(srv, &partitionServer{rows: map[string][]string{
		"partition-a": {"1", "2"},
		"partition-b": {"3"},
		"partition-c": {},
	}})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	t.Setenv("SPANNER_EMULATOR_HOST", lis.Addr().String())

	p, s := beam.NewPipelineWithRoot()
	rows := Query(s, "projects/fake-proj/instances/fake-instance/databases/fake-db", partitionedQuery, reflect.TypeOf(TestDto{}))

	passert.Equals(s, rows, TestDto{One: "one", Two: 1}, TestDto{One: "one", Two: 2}, TestDto{One: "one", Two: 3})
	ptest.RunAndValidate(t, p)
}

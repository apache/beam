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

package runnerlib

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime/graphx"
	pipepb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/pipeline_v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

func TestDialEndpoint_defaultCloses(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	go gs.Serve(lis)
	t.Cleanup(func() {
		gs.Stop()
		lis.Close()
	})

	cc, closeFn, err := dialEndpoint(context.Background(), lis.Addr().String(), time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	closeFn()
	if cc.GetState() != connectivity.Shutdown {
		t.Fatalf("default Dial left the connection in state %v", cc.GetState())
	}
}

func TestDialEndpoint_customDoesNotClose(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	go gs.Serve(lis)
	t.Cleanup(func() {
		gs.Stop()
		lis.Close()
	})

	want, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { want.Close() })

	var n int
	cc, closeFn, err := dialEndpoint(context.Background(), lis.Addr().String(), time.Second, func(ctx context.Context, endpoint string, timeout time.Duration) (*grpc.ClientConn, error) {
		n++
		return want, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("Dial called %d times, want 1", n)
	}
	if cc != want {
		t.Fatal("dialEndpoint did not return the Dial connection")
	}
	closeFn()
	if want.GetState() == connectivity.Shutdown {
		t.Fatal("closeFn closed a connection Dial returned")
	}
}

func TestExecute_customDialNotClosed(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	go gs.Serve(lis)
	t.Cleanup(func() {
		gs.Stop()
		lis.Close()
	})

	cc, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })

	worker := filepath.Join(t.TempDir(), "worker")
	if err := os.WriteFile(worker, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	p := &pipepb.Pipeline{
		Components: &pipepb.Components{
			Environments: map[string]*pipepb.Environment{
				"go": {
					Dependencies: []*pipepb.ArtifactInformation{{
						RoleUrn: graphx.URNArtifactGoWorkerRole,
					}},
				},
			},
		},
	}
	var n int
	_, _ = Execute(context.Background(), p, lis.Addr().String(), &JobOptions{
		Worker: worker,
		Dial: func(ctx context.Context, endpoint string, timeout time.Duration) (*grpc.ClientConn, error) {
			n++
			return cc, nil
		},
	}, true)
	if n == 0 {
		t.Fatal("Execute did not call Dial")
	}
	if cc.GetState() == connectivity.Shutdown {
		t.Fatal("Execute closed a connection Dial returned")
	}
}

func TestStage_customDialNotClosed(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer()
	go gs.Serve(lis)
	t.Cleanup(func() {
		gs.Stop()
		lis.Close()
	})

	cc, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })

	worker := filepath.Join(t.TempDir(), "worker")
	if err := os.WriteFile(worker, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}

	var n int
	_, _ = stage(context.Background(), "id", lis.Addr().String(), worker, "token", func(ctx context.Context, endpoint string, timeout time.Duration) (*grpc.ClientConn, error) {
		n++
		return cc, nil
	})
	if n != 1 {
		t.Fatalf("stage Dial called %d times, want 1", n)
	}
	if cc.GetState() == connectivity.Shutdown {
		t.Fatal("stage closed a connection Dial returned")
	}
}

func TestDialEndpoint_errorCloserIsSafe(t *testing.T) {
	_, closeFn, err := dialEndpoint(context.Background(), "127.0.0.1:1", time.Millisecond, func(ctx context.Context, endpoint string, timeout time.Duration) (*grpc.ClientConn, error) {
		return nil, context.DeadlineExceeded
	})
	if err == nil {
		t.Fatal("want error")
	}
	closeFn()
}

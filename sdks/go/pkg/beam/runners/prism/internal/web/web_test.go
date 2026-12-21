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

package web

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	jobpb "github.com/apache/beam/sdks/v2/go/pkg/beam/model/jobmanagement_v1"
	"google.golang.org/grpc"
)

type fakeJobServiceClient struct {
	jobpb.JobServiceClient
	canceledJobID string
}

func (f *fakeJobServiceClient) GetJobs(ctx context.Context, in *jobpb.GetJobsRequest, opts ...grpc.CallOption) (*jobpb.GetJobsResponse, error) {
	return &jobpb.GetJobsResponse{}, nil
}

func (f *fakeJobServiceClient) Cancel(ctx context.Context, in *jobpb.CancelJobRequest, opts ...grpc.CallOption) (*jobpb.CancelJobResponse, error) {
	f.canceledJobID = in.GetJobId()
	return &jobpb.CancelJobResponse{State: jobpb.JobState_CANCELLING}, nil
}

func TestLocalHostMiddleware(t *testing.T) {
	handler := newHandler(&fakeJobServiceClient{})

	tests := []struct {
		name       string
		host       string
		wantStatus int
	}{
		{"localhost with port", "localhost:8074", http.StatusOK},
		{"localhost without port", "localhost", http.StatusOK},
		{"ipv4 loopback with port", "127.0.0.1:8074", http.StatusOK},
		{"ipv6 loopback with port", "[::1]:8074", http.StatusOK},
		{"foreign host", "evil.example:8074", http.StatusForbidden},
		{"foreign ip", "192.0.2.1:8074", http.StatusForbidden},
		{"localhost prefix spoof", "localhost.evil.example:8074", http.StatusForbidden},
		{"empty host", "", http.StatusForbidden},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Host = tc.host
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			if rr.Code != tc.wantStatus {
				t.Errorf("GET / with Host=%q: got status %d, want %d", tc.host, rr.Code, tc.wantStatus)
			}
		})
	}
}

func TestJobCancelCrossOriginAndContentTypeProtection(t *testing.T) {
	tests := []struct {
		name         string
		host         string
		origin       string
		secFetchSite string
		contentType  string
		wantStatus   int
		wantCanceled string
	}{
		{
			name:         "same-origin json post succeeds",
			host:         "localhost:8074",
			origin:       "http://localhost:8074",
			secFetchSite: "same-origin",
			contentType:  "application/json",
			wantStatus:   http.StatusOK,
			wantCanceled: "job-001",
		},
		{
			name:         "direct local curl json post without origin succeeds",
			host:         "localhost:8074",
			contentType:  "application/json; charset=utf-8",
			wantStatus:   http.StatusOK,
			wantCanceled: "job-001",
		},
		{
			name:         "cross-origin text/plain post rejected",
			host:         "localhost:8074",
			origin:       "https://evil.example",
			secFetchSite: "cross-site",
			contentType:  "text/plain",
			wantStatus:   http.StatusForbidden,
		},
		{
			name:        "cross-origin json post rejected",
			host:        "localhost:8074",
			origin:      "https://evil.example",
			contentType: "application/json",
			wantStatus:  http.StatusForbidden,
		},
		{
			name:         "cross-site Sec-Fetch-Site rejected",
			host:         "localhost:8074",
			secFetchSite: "cross-site",
			contentType:  "application/json",
			wantStatus:   http.StatusForbidden,
		},
		{
			name:        "null origin rejected",
			host:        "localhost:8074",
			origin:      "null",
			contentType: "application/json",
			wantStatus:  http.StatusForbidden,
		},
		{
			name:        "same-origin text/plain post rejected with 415",
			host:        "localhost:8074",
			origin:      "http://localhost:8074",
			contentType: "text/plain",
			wantStatus:  http.StatusUnsupportedMediaType,
		},
		{
			name:        "foreign host rejected",
			host:        "evil.example:8074",
			origin:      "http://evil.example:8074",
			contentType: "application/json",
			wantStatus:  http.StatusForbidden,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeJobServiceClient{}
			handler := newHandler(fake)
			req := httptest.NewRequest(http.MethodPost, "/job/cancel/", strings.NewReader(`{"job_id":"job-001"}`))
			req.Host = tc.host
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			if tc.secFetchSite != "" {
				req.Header.Set("Sec-Fetch-Site", tc.secFetchSite)
			}
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}

			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			if rr.Code != tc.wantStatus {
				t.Errorf("POST /job/cancel/ got status %d, want %d (body=%q)", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if fake.canceledJobID != tc.wantCanceled {
				t.Errorf("canceledJobID = %q, want %q", fake.canceledJobID, tc.wantCanceled)
			}
		})
	}
}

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

package databaseio

import (
	"fmt"
	"strings"
	"testing"
)

func TestValueTemplateGenerator_generate(t *testing.T) {
	tests := []struct {
		generator   *valueTemplateGenerator
		rowCount    int
		columnCount int
		expected    string
	}{
		{
			generator:   &valueTemplateGenerator{"postgres"},
			rowCount:    4,
			columnCount: 3,
			expected:    "($1,$2,$3),($4,$5,$6),($7,$8,$9),($10,$11,$12)",
		},
		{
			generator:   &valueTemplateGenerator{"postgres"},
			rowCount:    0,
			columnCount: 10,
			expected:    "",
		},
		{
			generator:   &valueTemplateGenerator{"pgx"},
			rowCount:    4,
			columnCount: 3,
			expected:    "($1,$2,$3),($4,$5,$6),($7,$8,$9),($10,$11,$12)",
		},
		{
			generator:   &valueTemplateGenerator{"mysql"},
			rowCount:    4,
			columnCount: 3,
			expected:    "(?,?,?),(?,?,?),(?,?,?),(?,?,?)",
		},
		{
			generator:   &valueTemplateGenerator{"mysql"},
			rowCount:    0,
			columnCount: 10,
			expected:    "",
		},
	}

	for _, test := range tests {
		test := test
		t.Run(fmt.Sprintf("(generator[%v], rowCount = %v, columnCount = %v)",
			test.generator.driver, test.rowCount, test.columnCount), func(t *testing.T) {
			result := test.generator.generate(test.rowCount, test.columnCount)
			if result != test.expected {
				t.Fatalf("generator[%v] generated unexpected values string. got \"%v\", want \"%v\"",
					test.generator.driver, result, test.expected)
			}
		})
	}
}

func TestNewWriterIdentifiers(t *testing.T) {
	valid := []struct {
		name    string
		table   string
		columns []string
	}{
		{name: "simple", table: "orders", columns: []string{"id", "order_total", "col$1"}},
		{name: "qualified table", table: "public.orders", columns: []string{"id", "_internal"}},
		{name: "catalog qualified table", table: "cat.public.orders", columns: []string{"id"}},
	}
	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			w, err := newWriter("postgres", 10, tc.table, tc.columns)
			if err != nil {
				t.Fatalf("newWriter(%q, %v) unexpected error: %v", tc.table, tc.columns, err)
			}
			if w == nil {
				t.Fatalf("newWriter(%q, %v) returned nil writer", tc.table, tc.columns)
			}
		})
	}

	invalid := []struct {
		name    string
		table   string
		columns []string
		want    string
	}{
		{name: "table with semicolon", table: "orders; other", columns: []string{"id"}, want: "invalid SQL identifier"},
		{name: "table with space", table: "orders other", columns: []string{"id"}, want: "invalid SQL identifier"},
		{name: "column with semicolon", table: "orders", columns: []string{"id; other"}, want: "invalid SQL column identifier"},
		{name: "column with quotes", table: "orders", columns: []string{`"id"`}, want: "invalid SQL column identifier"},
		{name: "column with dot", table: "orders", columns: []string{"orders.id"}, want: "invalid SQL column identifier"},
		{name: "column starting with dollar", table: "orders", columns: []string{"$id"}, want: "invalid SQL column identifier"},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			if _, err := newWriter("postgres", 10, tc.table, tc.columns); err == nil {
				t.Fatalf("newWriter(%q, %v) accepted invalid identifier, want error", tc.table, tc.columns)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("newWriter(%q, %v) error = %v, want substring %q", tc.table, tc.columns, err, tc.want)
			}
		})
	}
}

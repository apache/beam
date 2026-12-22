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
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/direct"
	_ "github.com/apache/beam/sdks/v2/go/pkg/beam/runners/prism"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/passert"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/ptest"
	_ "github.com/proullon/ramsql/driver"
)

func TestMain(m *testing.M) {
	ptest.Main(m)
}

type Address struct {
	Street        string
	Street_number int
}

func TestRead(t *testing.T) {
	db, err := sql.Open("ramsql", "user:password@/dbname")
	if err != nil {
		t.Fatalf("Test infra failure: Failed to open database with error %v", err)
	}
	defer db.Close()
	if err = insertTestData(db); err != nil {
		t.Fatalf("Test infra failure: Failed to create/populate table with error %v", err)
	}

	p, s := beam.NewPipelineWithRoot()
	elements := Read(s, "ramsql", "user:password@/dbname", "address", reflect.TypeOf(Address{}))
	passert.Count(s, elements, "NumElements", 2)
	passert.Equals(s, elements, Address{Street: "orchard lane", Street_number: 1}, Address{Street: "morris st", Street_number: 200})

	ptest.RunAndValidate(t, p)
}

func TestQuery(t *testing.T) {
	db, err := sql.Open("ramsql", "user:password@/dbname2")
	if err != nil {
		t.Fatalf("Test infra failure: Failed to open database with error %v", err)
	}
	defer db.Close()
	if err = insertTestData(db); err != nil {
		t.Fatalf("Test infra failure: Failed to create/populate table with error %v", err)
	}

	p, s := beam.NewPipelineWithRoot()
	read := Query(s, "ramsql", "user:password@/dbname2", "SELECT * FROM address WHERE street_number < 10", reflect.TypeOf(Address{}))

	passert.Count(s, read, "NumElementsFromRead", 1)
	passert.Equals(s, read, Address{Street: "orchard lane", Street_number: 1})

	ptest.RunAndValidate(t, p)
}

func TestReadRejectsInvalidTable(t *testing.T) {
	db, err := sql.Open("ramsql", "user:password@/dbname3")
	if err != nil {
		t.Fatalf("Test infra failure: Failed to open database with error %v", err)
	}
	defer db.Close()
	if err = insertTestData(db); err != nil {
		t.Fatalf("Test infra failure: Failed to create/populate table with error %v", err)
	}

	tests := []struct {
		name  string
		table string
		want  string
	}{
		{name: "empty table", table: "", want: "identifier must not be empty"},
		{name: "table with space", table: "address WHERE street_number < 10", want: "invalid SQL identifier"},
		{name: "invalid second segment", table: "public.1address", want: "invalid SQL identifier"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p, s := beam.NewPipelineWithRoot()
			Read(s, "ramsql", "user:password@/dbname3", tc.table, reflect.TypeOf(Address{}))

			if err := ptest.Run(p); err == nil {
				t.Fatalf("Read(%q) accepted invalid table identifier, want error", tc.table)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Read(%q) error = %v, want substring %q", tc.table, err, tc.want)
			}
		})
	}
}

func TestQueryEmptySQLUnchanged(t *testing.T) {
	p, s := beam.NewPipelineWithRoot()
	Query(s, "ramsql", "user:password@/unused", "", reflect.TypeOf(Address{}))

	err := ptest.Run(p)
	if err == nil {
		t.Fatalf("Query with empty SQL unexpectedly succeeded")
	}
	if strings.Contains(err.Error(), "identifier must not be empty") {
		t.Fatalf("Query with empty SQL was routed to Read table validation: %v", err)
	}
}

func TestWriteRejectsInvalidIdentifiers(t *testing.T) {
	tests := []struct {
		name    string
		table   string
		columns []string
		want    string
	}{
		{name: "empty table", table: "", want: "identifier must not be empty"},
		{name: "table with space", table: "address where 1=0", want: "invalid SQL identifier"},
		{name: "table with semicolon", table: "address; other", want: "invalid SQL identifier"},
		{name: "table with quotes", table: `"address"`, want: "invalid SQL identifier"},
		{name: "table with leading dot", table: ".address", want: "invalid SQL identifier"},
		{name: "table with trailing dot", table: "address.", want: "invalid SQL identifier"},
		{name: "table with empty segment", table: "public..address", want: "invalid SQL identifier"},
		{name: "table starting with digit", table: "1address", want: "invalid SQL identifier"},
		{name: "table starting with dollar", table: "$address", want: "invalid SQL identifier"},
		{name: "table invalid second segment", table: "public.1address", want: "invalid SQL identifier"},
		{name: "table with non-ASCII", table: "café", want: "invalid SQL identifier"},
		{name: "table with hyphen", table: "addr-table", want: "invalid SQL identifier"},
		{name: "column with semicolon", table: "address", columns: []string{"street; other"}, want: "invalid SQL column identifier"},
		{name: "column with dot", table: "address", columns: []string{"public.street"}, want: "invalid SQL column identifier"},
		{name: "column starting with dollar", table: "address", columns: []string{"$street"}, want: "invalid SQL column identifier"},
		{name: "later invalid column", table: "address", columns: []string{"street", "bad; col"}, want: "invalid SQL column identifier"},
		{name: "empty column", table: "address", columns: []string{""}, want: "invalid SQL column identifier"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fn := &writeFn{
				Driver:  "ramsql",
				Dsn:     "user:password@/unused",
				Table:   tc.table,
				Columns: tc.columns,
				Type:    beam.EncodedType{T: reflect.TypeOf(Address{})},
			}
			err := fn.ProcessElement(context.Background(), 0, func(*beam.X) bool { return false })
			if err == nil {
				t.Fatalf("ProcessElement accepted table=%q columns=%v, want error", tc.table, tc.columns)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("ProcessElement error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func insertTestData(db *sql.DB) error {
	_, err := db.Exec("CREATE TABLE address (street TEXT, street_number INT);")
	if err != nil {
		return err
	}
	_, err = db.Exec("INSERT INTO address (street, street_number) VALUES ('orchard lane', 1);")
	if err != nil {
		return err
	}
	_, err = db.Exec("INSERT INTO address (street, street_number) VALUES ('morris st', 200);")
	if err != nil {
		return err
	}
	return nil
}

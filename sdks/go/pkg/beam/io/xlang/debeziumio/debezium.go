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

// Package debeziumio contains cross-language functionality for using Debezium
// (http://kafka.apache.org/). These transforms only work on runners that
// support cross-language transforms.
//
// # Setup
//
// Transforms specified here are cross-language transforms implemented in a
// different SDK (listed below). During pipeline construction, the Go SDK will
// need to connect to an expansion service containing information on these
// transforms in their native SDK.
//
// To use an expansion service, it must be run as a separate process accessible
// during pipeline construction. The address of that process must be passed to
// the transforms in this package.
//
// The version of the expansion service should match the version of the Beam SDK
// being used. For numbered releases of Beam, these expansions services are
// released to the Maven repository as modules. For development versions of
// Beam, it is recommended to build and run it from source using Gradle.
//
// # Current supported SDKs including expansion service modules
//
// Java:
//   - Vendored Module: beam-sdks-java-io-debezium-expansion-service
//   - Run via Gradle: ./gradlew :sdks:java:io:debezium:expansion-service:shadowJar
//     java -jar <path-to-debezium-jar> <port>
//   - Reference Class: org.apache.beam.io.debezium.DebeziumIO
package debeziumio

import (
	"reflect"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/runtime/xlangx"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/typex"
)

// DriverClassName is the type for valid and supported Database connectors for Debezium IO.
type DriverClassName string

const (
	// MySQL connector for Debezium
	MySQL DriverClassName = "MySQL"
	// PostgreSQL connector for Debezium
	PostgreSQL = "PostgreSQL"
	// SQLServer connector for Debezium
	SQLServer DriverClassName = "SQLServer"
	// Oracle connector for Debezium
	Oracle DriverClassName = "Oracle"
	// DB2 connector for Debezium
	DB2 DriverClassName = "DB2"
)

const serviceGradleTarget = ":sdks:java:io:debezium:expansion-service:shadowJar"

var autoStartupAddress = xlangx.UseAutomatedJavaExpansionService(serviceGradleTarget)

const readURN = "beam:transform:org.apache.beam:debezium_read:v1"

// readFromDebeziumSchema is config schema that matches exactly with the Java's Debezium IO
// for cross language payload.
type readFromDebeziumSchema struct {
	ConnectorClass       string
	Username             string
	Password             string
	Host                 string
	Port                 string
	MaxNumberOfRecords   *int64
	MaxTimeToRun         *int64
	ConnectionProperties []string
	StartOffset          []string
	OffsetStoragePath    *string
	FullMetadata         *bool
	SchemaChangeEvents   *bool
	HeartbeatEvents      *bool
}

type debeziumConfig struct {
	expansionAddr string
	readSchema    *readFromDebeziumSchema
}

// readOption facilitates additional parameters to debeziumio.Read() Ptransform.
type readOption func(*debeziumConfig)

// Read is an external PTransform which reads from Debezium and returns a
// JSON string. It requires the address of an expansion service for Debezium IO.
// If both the  host and port address are provided as "", an appropriate expansion
// service will be automatically started; however this is slower than having a
// persistent expansion service running.
//
// Example:
//
//	username := "debezium"
//	password := "dbz"
//	host := "localhost"
//	port := "5432"
//	connectorClass := debeziumIO.POSTGRESQL
//	maxrecords := 1
//	debeziumio.Read(s.Scope("Read from debezium"), expansionAddr, username, password, host, port, connectorClass,
//	                reflectx.String, debeziumio.MaxRecord(maxrecords), debeziumio.ExpansionAddr("localhost:9000"))
func Read(s beam.Scope, username, password, host, port string, connectorClass DriverClassName, t reflect.Type, opts ...readOption) beam.PCollection {
	rfds := readFromDebeziumSchema{
		ConnectorClass: string(connectorClass),
		Username:       username,
		Password:       password,
		Host:           host,
		Port:           port,
	}
	dc := debeziumConfig{readSchema: &rfds}
	for _, opt := range opts {
		opt(&dc)
	}

	expansionAddr := dc.expansionAddr
	if dc.expansionAddr == "" {
		expansionAddr = autoStartupAddress
	}

	pl := beam.CrossLanguagePayload(rfds)
	outT := beam.UnnamedOutput(typex.New(t))
	out := beam.CrossLanguage(s, readURN, pl, expansionAddr, nil, outT)
	return out[beam.UnnamedOutputTag()]
}

// MaxRecord specifies maximum number of records to be fetched before stop.
func MaxRecord(r int64) readOption {
	return func(cfg *debeziumConfig) {
		cfg.readSchema.MaxNumberOfRecords = &r
	}
}

// MaxTimeToRun specifies maximum number of milliseconds to run before stop.
func MaxTimeToRun(r int64) readOption {
	return func(cfg *debeziumConfig) {
		cfg.readSchema.MaxTimeToRun = &r
	}
}

// ConnectionProperties specifies properties of the debezium connection passed as
// a string with format [propertyName=property;]*
// Set provide.transaction.metadata=true to add a transaction key to records and
// emit transaction BEGIN/END records.
func ConnectionProperties(cp []string) readOption {
	return func(cfg *debeziumConfig) {
		cfg.readSchema.ConnectionProperties = cp
	}
}

// StartOffset specifies the offset from which the connector should resume consuming
// changes. Each entry must be a "key=value" string, where numeric values are encoded
// as their decimal string representation.
//
// Example for PostgreSQL:
//
//	debeziumio.StartOffset([]string{"lsn=28160840"})
//
// Example for MySQL:
//
//	debeziumio.StartOffset([]string{"file=binlog.000001", "pos=156"})
//
// Obtain the offset from the output of a previous pipeline run. Numeric values such
// as LSN or binlog position are automatically parsed to Long on the Java side.
func StartOffset(offset []string) readOption {
	return func(cfg *debeziumConfig) {
		cfg.readSchema.StartOffset = offset
	}
}

// OffsetStoragePath sets a path where the connector offset is automatically saved after each
// checkpoint and loaded on pipeline startup, allowing the pipeline to resume from where it
// left off without any manual offset management.
//
// The path can be on any filesystem supported by the active Beam runner
// (local disk, GCS, S3, etc.).
//
// Example:
//
//	debeziumio.OffsetStoragePath("gs://my-bucket/debezium/orders-offset.json")
//
// When set, takes precedence over StartOffset.
func OffsetStoragePath(path string) readOption {
	return func(cfg *debeziumConfig) {
		cfg.readSchema.OffsetStoragePath = &path
	}
}

// FullMetadata adds op and all Debezium source fields not already present
// (e.g. MySQL file, pos, row, ts_ms; PostgreSQL lsn, txId, ts_ms) to the
// metadata of each JSON record. By default, only connector, version, name,
// database, schema and table are included.
//
// Example:
//
//	debeziumio.Read(s, username, password, host, port, debeziumio.MySQL,
//	                reflectx.String, debeziumio.FullMetadata())
func FullMetadata() readOption {
	return func(cfg *debeziumConfig) {
		b := true
		cfg.readSchema.FullMetadata = &b
	}
}

// SchemaChangeEvents adds databaseName, schemaName, ddl, ts_ms and tableChanges
// to the schema change records that the MySQL, Oracle, SQL Server and Db2
// connectors emit, including during the initial snapshot. MySQL and Oracle
// emit one for each DDL statement they capture. SQL Server and Db2 only emit a
// CREATE or ALTER when a table's CDC capture instance is added or replaced,
// and never a DROP. They don't capture the DDL statement, so their ddl is null
// for snapshot records and "N/A" for live changes. The records keep metadata,
// before and after. Debezium emits these records unless
// include.schema.changes=false.
//
// Example:
//
//	debeziumio.Read(s, username, password, host, port, debeziumio.MySQL,
//	                reflectx.String, debeziumio.SchemaChangeEvents())
func SchemaChangeEvents() readOption {
	return func(cfg *debeziumConfig) {
		b := true
		cfg.readSchema.SchemaChangeEvents = &b
	}
}

// HeartbeatEvents maps the heartbeat records that the connector emits when
// heartbeat.interval.ms is greater than 0 to ts_ms. Otherwise, the pipeline
// fails on the first one. The connector restarts, and the interval with it,
// each time a poll returns no records or after about a second of polling, so
// set the interval to a few milliseconds, such as 10.
//
// Example:
//
//	debeziumio.Read(s, username, password, host, port, debeziumio.PostgreSQL,
//	                reflectx.String, debeziumio.HeartbeatEvents(),
//	                debeziumio.ConnectionProperties([]string{"heartbeat.interval.ms=10"}))
func HeartbeatEvents() readOption {
	return func(cfg *debeziumConfig) {
		b := true
		cfg.readSchema.HeartbeatEvents = &b
	}
}

// ExpansionAddr sets the expansion service address to use for DebeziumIO cross-langauage transform.
func ExpansionAddr(expansionAddr string) readOption {
	return func(cfg *debeziumConfig) {
		cfg.expansionAddr = expansionAddr
	}
}

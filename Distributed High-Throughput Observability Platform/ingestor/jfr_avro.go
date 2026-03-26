package main

import (
	"encoding/json"
	"time"

	"github.com/hamba/avro/v2"
)

// Stays in sync with telemetry-agent/src/main/resources/avro/JfrTelemetry.avsc
const jfrTelemetryAvroSchema = `{"type":"record","name":"JfrTelemetry","namespace":"com.observability.telemetry","fields":[{"name":"eventName","type":"string"},{"name":"startTimeNanos","type":"long"},{"name":"endTimeNanos","type":"long"},{"name":"jvmUser","type":["null","double"],"default":null},{"name":"jvmSystem","type":["null","double"],"default":null},{"name":"machineTotal","type":["null","double"],"default":null},{"name":"gcId","type":["null","long"],"default":null},{"name":"heapUsed","type":["null","long"],"default":null},{"name":"heapCommitted","type":["null","long"],"default":null}]}`

type jfrTelemetryAvro struct {
	EventName      string   `avro:"eventName" json:"eventName"`
	StartTimeNanos int64    `avro:"startTimeNanos" json:"startTimeNanos"`
	EndTimeNanos   int64    `avro:"endTimeNanos" json:"endTimeNanos"`
	JvmUser        *float64 `avro:"jvmUser" json:"jvmUser,omitempty"`
	JvmSystem      *float64 `avro:"jvmSystem" json:"jvmSystem,omitempty"`
	MachineTotal   *float64 `avro:"machineTotal" json:"machineTotal,omitempty"`
	GcId           *int64   `avro:"gcId" json:"gcId,omitempty"`
	HeapUsed       *int64   `avro:"heapUsed" json:"heapUsed,omitempty"`
	HeapCommitted  *int64   `avro:"heapCommitted" json:"heapCommitted,omitempty"`
}

var parsedJfrSchema avro.Schema

func init() {
	s, err := avro.Parse(jfrTelemetryAvroSchema)
	if err != nil {
		panic("jfr avro schema: " + err.Error())
	}
	parsedJfrSchema = s
}

// Confluent wire: magic 0x00 + BE schema id + Avro payload
func tryParseJfrConfluentAvro(value []byte) (parsedRow, bool) {
	if len(value) < 6 || value[0] != 0 {
		return parsedRow{}, false
	}
	payload := value[5:]

	var rec jfrTelemetryAvro
	if err := avro.Unmarshal(parsedJfrSchema, payload, &rec); err != nil {
		return parsedRow{}, false
	}

	sec := rec.EndTimeNanos / 1e9
	nsec := rec.EndTimeNanos % 1e9
	if nsec < 0 {
		nsec += 1e9
		sec--
	}
	ts := time.Unix(sec, nsec).UTC()

	b, err := json.Marshal(rec)
	if err != nil {
		return parsedRow{}, false
	}

	return parsedRow{
		ts:      ts,
		service: "jfr-agent",
		traceID: rec.EventName,
		payload: string(b),
	}, true
}

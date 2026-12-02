// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package xstream

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// Commands of the row LCRs that the reader handles.
const (
	cmdInsert   = "INSERT"
	cmdUpdate   = "UPDATE"
	cmdDelete   = "DELETE"
	cmdCommit   = "COMMIT"
	cmdLOBWrite = "LOB WRITE"
	cmdLOBTrim  = "LOB TRIM"
	cmdLOBErase = "LOB ERASE"
)

// lcr is one logical change record received from the outbound server, with
// its values copied out of the memory the Oracle client owns.
type lcr struct {
	// Row is false for DDL LCRs.
	Row     bool
	Command string
	Owner   string
	Object  string
	TxID    string
	// SCN is the SCN of the change, and CommitSCN the SCN its transaction
	// committed at. Both come from the position of the LCR.
	SCN       replication.SCN
	CommitSCN replication.SCN
	// SourceTime is the database host's wall-clock time of the change, labelled UTC.
	SourceTime time.Time
	// Username is the database user that made the change. It is empty unless
	// the capture process includes the username attribute.
	Username string
	// Old and New hold the column values by column name.
	Old map[string]any
	New map[string]any
}

// numberValue converts the text of an Oracle NUMBER into the value the
// LogMiner reader produces for it: an int64 when it is an integer that fits,
// otherwise a json.Number.
func numberValue(text string) any {
	text = strings.TrimSpace(text)
	if n, err := strconv.ParseInt(text, 10, 64); err == nil {
		return n
	}
	return json.Number(normalizeNumber(text))
}

// normalizeNumber adds the leading zero that Oracle leaves out of numbers
// between -1 and 1, so that the text is valid JSON.
func normalizeNumber(s string) string {
	switch {
	case strings.HasPrefix(s, "."):
		return "0" + s
	case strings.HasPrefix(s, "-."):
		return "-0" + s[1:]
	}
	return s
}

// binaryFloatValue converts a BINARY_FLOAT into the float64 that the LogMiner
// reader produces for it. Oracle writes a BINARY_FLOAT in redo SQL with 9
// significant digits, so 3.4e37 reads back as 3.3999999e+37, and widening the
// float32 directly would give 3.3999999014383402e+37 instead.
func binaryFloatValue(f float32) any {
	if text, ok := nonFinite(float64(f)); ok {
		return text
	}
	v, _ := strconv.ParseFloat(strconv.FormatFloat(float64(f), 'g', 9, 32), 64)
	return v
}

// binaryDoubleValue returns f, or its text when JSON cannot hold it.
func binaryDoubleValue(f float64) any {
	if text, ok := nonFinite(f); ok {
		return text
	}
	return f
}

func nonFinite(f float64) (string, bool) {
	switch {
	case math.IsNaN(f):
		return "NaN", true
	case math.IsInf(f, 1):
		return "Inf", true
	case math.IsInf(f, -1):
		return "-Inf", true
	}
	return "", false
}

// decodeUTF16 converts big-endian (or, when littleEndian is set, little-endian)
// UTF-16 bytes into a string.
func decodeUTF16(b []byte, littleEndian bool) string {
	units := make([]uint16, 0, len(b)/2)
	for i := 0; i+1 < len(b); i += 2 {
		if littleEndian {
			units = append(units, uint16(b[i])|uint16(b[i+1])<<8)
		} else {
			units = append(units, uint16(b[i])<<8|uint16(b[i+1]))
		}
	}
	return string(utf16.Decode(units))
}

// oracleDate converts the 7 byte Oracle internal DATE format into a time.
func oracleDate(b []byte) (time.Time, error) {
	if len(b) < 7 {
		return time.Time{}, fmt.Errorf("oracle date has %d bytes, want 7", len(b))
	}
	year := (int(b[0])-100)*100 + int(b[1]) - 100
	return time.Date(year, time.Month(b[2]), int(b[3]), int(b[4])-1, int(b[5])-1, int(b[6])-1, 0, time.UTC), nil
}

// wallClockIn returns the wall-clock fields of t as a time in zone. The Oracle
// client reports zoneless times, which the session labels UTC.
func wallClockIn(t time.Time, zone *time.Location) time.Time {
	if zone == nil || t.IsZero() {
		return t
	}
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), zone)
}

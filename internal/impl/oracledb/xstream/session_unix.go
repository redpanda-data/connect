//go:build darwin || freebsd || linux || netbsd

// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package xstream

import (
	"fmt"
	"time"
	"unsafe"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	// ackIntervalSecs is how long the outbound server keeps one receive call
	// open while LCRs flow. The processed low watermark can only be sent
	// between calls, so this bounds how stale it gets.
	ackIntervalSecs = 5
	// maxTableColumns is the most columns an Oracle table can have (4096 with
	// MAX_COLUMNS=EXTENDED in 23ai).
	maxTableColumns = 4096
	// idleTimeoutSecs is how long a receive call waits for an LCR before it
	// returns. It bounds how long a shutdown waits for an idle stream.
	idleTimeoutSecs = 1
)

// ociSession is a connection to the database that is attached to an XStream
// outbound server. It is not safe for concurrent use, and all calls must come
// from one OS thread.
type ociSession struct {
	env, err, srv, svc, auth unsafe.Pointer
	serverAttached           bool
	sessionBegun             bool
	xstreamAttached          bool
	xstreamWasAttached       bool
	lobEnabled               bool

	// Scratch arrays for OCILCRRowColumnInfoGet, grown to the widest row seen.
	names  []unsafe.Pointer
	nlens  []uint16
	dtyps  []uint16
	values []unsafe.Pointer
	inds   []int16
	alens  []uint16
	csetf  []uint8
	flags  []uint64
	csids  []uint16
}

func init() {
	openSession = func(cfg *Config) (session, error) {
		return newOCISession(cfg)
	}
}

// newOCISession loads the Oracle client library and logs on to the database.
func newOCISession(cfg *Config) (*ociSession, error) {
	if err := loadLibrary(cfg.ClientLibraryPath); err != nil {
		return nil, err
	}
	s := &ociSession{lobEnabled: cfg.LOBEnabled}
	// AL32UTF8 for both character sets, so that the client converts all
	// character data to UTF-8.
	if rc := ociEnvNlsCreate(&s.env, ociObject|ociThreaded, nil, nil, nil, nil, 0, nil, csidAL32UTF8, csidAL32UTF8); rc != ociSuccess {
		return nil, fmt.Errorf("creating the Oracle client environment failed with code %d: check that ORACLE_HOME points to the client installation, or use Oracle Instant Client", rc)
	}
	for _, h := range []struct {
		ptr *unsafe.Pointer
		typ uint32
	}{{&s.err, ociHTypeError}, {&s.srv, ociHTypeServer}, {&s.svc, ociHTypeSvcCtx}, {&s.auth, ociHTypeSession}} {
		if rc := ociHandleAlloc(s.env, h.ptr, h.typ, 0, nil); rc != ociSuccess {
			s.Close(false)
			return nil, fmt.Errorf("allocating an Oracle client handle of type %d failed with code %d", h.typ, rc)
		}
	}

	target := []byte(cfg.Target.ConnectString)
	if err := s.check("connecting to the database", ociServerAttach(s.srv, s.err, bytePtr(target), int32(len(target)), ociDefault)); err != nil {
		s.Close(false)
		return nil, err
	}
	s.serverAttached = true

	ack, idle := uint32(ackIntervalSecs), uint32(idleTimeoutSecs)
	user, password := []byte(cfg.Target.Username), []byte(cfg.Target.Password)
	for _, a := range []struct {
		op       string
		target   unsafe.Pointer
		typ      uint32
		value    unsafe.Pointer
		size     uint32
		attrType uint32
	}{
		{"setting the server of the service context", s.svc, ociHTypeSvcCtx, s.srv, 0, ociAttrServer},
		{"setting the XStream ack interval", s.srv, ociHTypeServer, unsafe.Pointer(&ack), 0, ociAttrXStreamAckInterval},
		{"setting the XStream idle timeout", s.srv, ociHTypeServer, unsafe.Pointer(&idle), 0, ociAttrXStreamIdleTimeout},
		{"setting the username", s.auth, ociHTypeSession, unsafe.Pointer(bytePtr(user)), uint32(len(user)), ociAttrUsername},
		{"setting the password", s.auth, ociHTypeSession, unsafe.Pointer(bytePtr(password)), uint32(len(password)), ociAttrPassword},
	} {
		if err := s.check(a.op, ociAttrSet(a.target, a.typ, a.value, a.size, a.attrType, s.err)); err != nil {
			s.Close(false)
			return nil, err
		}
	}
	if err := s.check("logging on to the database", ociSessionBegin(s.svc, s.err, s.auth, ociCredRDBMS, ociDefault)); err != nil {
		s.Close(false)
		return nil, err
	}
	s.sessionBegun = true
	if err := s.check("setting the session of the service context", ociAttrSet(s.svc, ociHTypeSvcCtx, s.auth, 0, ociAttrSession, s.err)); err != nil {
		s.Close(false)
		return nil, err
	}
	return s, nil
}

// check converts the return code of an OCI call into an error.
func (s *ociSession) check(op string, rc int32) error {
	if rc == ociSuccess || rc == ociSuccessWithInfo {
		return nil
	}
	e := &ociError{op: op}
	if s.err != nil {
		buf := make([]byte, 3072)
		var code int32
		if ociErrorGet(s.err, 1, nil, &code, &buf[0], uint32(len(buf)), ociHTypeError) == ociSuccess {
			n := 0
			for n < len(buf) && buf[n] != 0 {
				n++
			}
			for n > 0 && (buf[n-1] == '\n' || buf[n-1] == ' ') {
				n--
			}
			e.code, e.msg = int(code), string(buf[:n])
		}
	}
	if e.msg == "" {
		e.msg = fmt.Sprintf("OCI return code %d", rc)
	}
	return e
}

// position converts scn into an LCR position.
func (s *ociSession) position(scn replication.SCN) ([]byte, error) {
	var num [ociNumberSize]byte
	v := uint64(scn)
	if err := s.check("converting an SCN to a number", ociNumberFromInt(s.err, unsafe.Pointer(&v), 8, ociNumberUnsigned, unsafe.Pointer(&num[0]))); err != nil {
		return nil, err
	}
	pos := make([]byte, lcrMaxPositionLen)
	var n uint16
	if err := s.check("converting an SCN to a position", ociLCRSCNToPosition2(s.svc, s.err, &pos[0], &n, unsafe.Pointer(&num[0]), lcrIDVersion2, ociDefault)); err != nil {
		return nil, err
	}
	return pos[:n], nil
}

// scnsFromPosition returns the SCN and the commit SCN held in an LCR position.
func (s *ociSession) scnsFromPosition(pos unsafe.Pointer, n uint16) (scn, commitSCN replication.SCN, err error) {
	var a, b [ociNumberSize]byte
	if err := s.check("reading the SCNs of a position", ociLCRSCNsFromPosition(s.svc, s.err, (*byte)(pos), n, unsafe.Pointer(&a[0]), unsafe.Pointer(&b[0]), ociDefault)); err != nil {
		return 0, 0, err
	}
	var x, y uint64
	if err := s.check("converting an SCN", ociNumberToInt(s.err, unsafe.Pointer(&a[0]), 8, ociNumberUnsigned, unsafe.Pointer(&x))); err != nil {
		return 0, 0, err
	}
	if err := s.check("converting a commit SCN", ociNumberToInt(s.err, unsafe.Pointer(&b[0]), 8, ociNumberUnsigned, unsafe.Pointer(&y))); err != nil {
		return 0, 0, err
	}
	return replication.SCN(x), replication.SCN(y), nil
}

// Attach attaches to the outbound server. The server sends the LCRs after the
// position of start.
func (s *ociSession) Attach(server string, start replication.SCN) error {
	pos, err := s.position(start)
	if err != nil {
		return err
	}
	name := []byte(server)
	if err := s.check(fmt.Sprintf("attaching to XStream outbound server %q", server),
		ociXStreamOutAttach(s.svc, s.err, bytePtr(name), uint16(len(name)), bytePtr(pos), uint16(len(pos)), ociDefault)); err != nil {
		return err
	}
	s.xstreamAttached, s.xstreamWasAttached = true, true
	return nil
}

// ReceiveBatch receives LCRs until the outbound server ends the batch, which
// it does at a transaction boundary once the ack interval has passed, or when
// the stream is idle. It calls handle for each LCR. It returns the fetch low
// watermark: the outbound server has sent every transaction that committed at
// or before that SCN.
//
// If handle fails, the batch is abandoned, and the session can only be closed.
func (s *ociSession) ReceiveBatch(handle func(*lcr) error) (replication.SCN, error) {
	var (
		lwm    [lcrMaxPositionLen]byte
		lwmLen uint16
	)
	for {
		var (
			lcrp    unsafe.Pointer
			lcrType uint8
			flag    uint64
		)
		rc := ociXStreamOutLCRReceive(s.svc, s.err, &lcrp, &lcrType, &flag, &lwm[0], &lwmLen, ociDefault)
		if rc != ociStillExecuting {
			if err := s.check("receiving from the XStream outbound server", rc); err != nil {
				return 0, err
			}
			break
		}
		l, err := s.decode(lcrp, lcrType)
		if err != nil {
			return 0, err
		}
		if flag&xstreamMoreRowData != 0 {
			if err := s.receiveChunks(l); err != nil {
				return 0, err
			}
		}
		if err := handle(l); err != nil {
			return 0, err
		}
	}
	if lwmLen == 0 {
		return 0, nil
	}
	_, commitSCN, err := s.scnsFromPosition(unsafe.Pointer(&lwm[0]), lwmLen)
	if err != nil {
		return 0, err
	}
	return commitSCN, nil
}

// decode copies an LCR out of the memory the Oracle client owns.
func (s *ociSession) decode(lcrp unsafe.Pointer, lcrType uint8) (*lcr, error) {
	var (
		srcDB, cmd, owner, oname, tag, txid, pos                      unsafe.Pointer
		srcDBLen, cmdLen, ownerLen, onameLen, tagLen, txidLen, posLen uint16
		oldCols, newCols                                              uint16
		srcTime                                                       [8]byte // OCIDate
		flag                                                          uint64
	)
	if err := s.check("reading an LCR header", ociLCRHeaderGet(s.svc, s.err, &srcDB, &srcDBLen, &cmd, &cmdLen, &owner, &ownerLen,
		&oname, &onameLen, &tag, &tagLen, &txid, &txidLen, unsafe.Pointer(&srcTime[0]), &oldCols, &newCols,
		&pos, &posLen, &flag, lcrp, ociDefault)); err != nil {
		return nil, err
	}
	l := &lcr{
		Row:        lcrType == lcrTypeRow,
		Command:    goString(cmd, int(cmdLen)),
		Owner:      goString(owner, int(ownerLen)),
		Object:     goString(oname, int(onameLen)),
		TxID:       goString(txid, int(txidLen)),
		SourceTime: ociDate(unsafe.Pointer(&srcTime[0])),
	}
	var err error
	if l.SCN, l.CommitSCN, err = s.scnsFromPosition(pos, posLen); err != nil {
		return nil, err
	}
	if !l.Row {
		return l, nil
	}
	// The header reports a new column count for a DELETE, but asking for
	// those columns fails, so the command decides which values to read.
	switch l.Command {
	case cmdInsert, cmdLOBWrite, cmdLOBTrim, cmdLOBErase:
		l.New, err = s.columns(lcrp, lcrColumnValueNew)
	case cmdUpdate:
		if l.Old, err = s.columns(lcrp, lcrColumnValueOld); err == nil {
			l.New, err = s.columns(lcrp, lcrColumnValueNew)
		}
	case cmdDelete:
		l.Old, err = s.columns(lcrp, lcrColumnValueOld)
	}
	if err != nil {
		return nil, fmt.Errorf("reading the columns of a %s on %s.%s: %w", l.Command, l.Owner, l.Object, err)
	}
	if l.Command != cmdCommit {
		if l.Username, err = s.username(lcrp); err != nil {
			return nil, err
		}
	}
	return l, nil
}

// lcrMaxAttributes is more than the number of extra attributes an LCR can have.
const lcrMaxAttributes = 16

// username returns the USERNAME extra attribute of an LCR, or "" when the
// capture process does not include it.
func (s *ociSession) username(lcrp unsafe.Pointer) (string, error) {
	var (
		n      uint16
		names  [lcrMaxAttributes]unsafe.Pointer
		nlens  [lcrMaxAttributes]uint16
		dtyps  [lcrMaxAttributes]uint16
		values [lcrMaxAttributes]unsafe.Pointer
		inds   [lcrMaxAttributes]int16
		alens  [lcrMaxAttributes]uint16
	)
	if err := s.check("reading LCR attributes", ociLCRAttributesGet(s.svc, s.err, &n, &names[0], &nlens[0], &dtyps[0], &values[0], &inds[0], &alens[0], lcrp, lcrMaxAttributes, ociDefault)); err != nil {
		return "", err
	}
	for i := range int(n) {
		if goString(names[i], int(nlens[i])) != "USERNAME" || inds[i] == ociIndNull {
			continue
		}
		if dtyps[i] == sqltCHR || dtyps[i] == sqltAFC {
			return goString(values[i], int(alens[i])), nil
		}
	}
	return "", nil
}

func (s *ociSession) growScratch(n int) {
	if len(s.names) >= n {
		return
	}
	s.names = make([]unsafe.Pointer, n)
	s.nlens = make([]uint16, n)
	s.dtyps = make([]uint16, n)
	s.values = make([]unsafe.Pointer, n)
	s.inds = make([]int16, n)
	s.alens = make([]uint16, n)
	s.csetf = make([]uint8, n)
	s.flags = make([]uint64, n)
	s.csids = make([]uint16, n)
}

// columns reads the old or the new column values of a row LCR.
func (s *ociSession) columns(lcrp unsafe.Pointer, valueType uint16) (map[string]any, error) {
	// The header counts are not a safe array size: an UPDATE can hold more
	// columns than it reports, and the call then fails with ORA-26813. So
	// always offer room for the most columns a table can have.
	s.growScratch(maxTableColumns)
	var n uint16
	if err := s.check("reading LCR columns", ociLCRRowColumnInfoGet(s.svc, s.err, valueType, &n, &s.names[0], &s.nlens[0], &s.dtyps[0],
		&s.values[0], &s.inds[0], &s.alens[0], &s.csetf[0], &s.flags[0], &s.csids[0], lcrp, maxTableColumns, ociDefault)); err != nil {
		return nil, err
	}
	out := make(map[string]any, n)
	for i := range int(n) {
		name := goString(s.names[i], int(s.nlens[i]))
		// A LOB column is reported here without its value. An empty LOB has
		// no chunks, so it stays empty. Otherwise the chunks that follow the
		// LCR replace this placeholder (see receiveChunks). With LOB capture
		// disabled the chunks are discarded, so the column stays empty, as
		// with LogMiner.
		if s.flags[i]&(lcrColumnLOBData|lcrColumnLongData|lcrColumnXMLData) != 0 {
			if s.dtyps[i] == sqltCHR || s.flags[i]&(lcrColumnNCLOB|lcrColumnXMLData) != 0 {
				out[name] = ""
			} else {
				out[name] = []byte{}
			}
			continue
		}
		if s.inds[i] == ociIndNull {
			out[name] = nil
			continue
		}
		v, err := s.value(s.dtyps[i], s.values[i], int(s.alens[i]), s.csids[i])
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", name, err)
		}
		out[name] = v
	}
	return out, nil
}

// value converts one column value into the Go value that the LogMiner reader
// produces for the same column type.
func (s *ociSession) value(dty uint16, p unsafe.Pointer, n int, csid uint16) (any, error) {
	if p == nil {
		return nil, nil
	}
	switch dty {
	case sqltCHR, sqltAFC:
		return charValue(goBytes(p, n), csid), nil
	case sqltVNU, sqltNUM:
		text, err := s.numberText(p)
		if err != nil {
			return nil, err
		}
		return numberValue(text), nil
	case sqltBIN:
		b := goBytes(p, n)
		if b == nil {
			b = []byte{}
		}
		return b, nil
	case sqltODT:
		return ociDate(p), nil
	case sqltDAT:
		return oracleDate(goBytes(p, n))
	case sqltTimestamp, sqltTimestampLZ:
		return s.timestamp(p, false)
	case sqltTimestampTZ:
		return s.timestamp(p, true)
	case sqltIntervalYM, sqltIntervalDS:
		return s.intervalText(p)
	case sqltBFLOAT, sqltIBFLOAT:
		return binaryFloatValue(*(*float32)(p)), nil
	case sqltBDOUBLE, sqltIBDOUBLE:
		return binaryDoubleValue(*(*float64)(p)), nil
	default:
		return nil, fmt.Errorf("unsupported Oracle data type code %d", dty)
	}
}

// charValue converts character data to a string.
func charValue(b []byte, csid uint16) string {
	switch csid {
	case csidAL16UTF16:
		return decodeUTF16(b, false)
	case csidUTF16:
		return decodeUTF16(b, true)
	}
	return string(b)
}

func (s *ociSession) numberText(num unsafe.Pointer) (string, error) {
	format := []byte("TM9")
	buf := make([]byte, 128)
	size := uint32(len(buf))
	if err := s.check("converting a number to text", ociNumberToText(s.err, num, &format[0], uint32(len(format)), nil, 0, &size, &buf[0])); err != nil {
		return "", err
	}
	return string(buf[:size]), nil
}

// ociDate converts an OCIDate struct into a time labelled UTC.
func ociDate(p unsafe.Pointer) time.Time {
	d := (*struct {
		Year                             int16
		Month, Day, Hour, Minute, Second uint8
	})(p)
	if d.Year == 0 && d.Month == 0 {
		return time.Time{}
	}
	return time.Date(int(d.Year), time.Month(d.Month), int(d.Day), int(d.Hour), int(d.Minute), int(d.Second), 0, time.UTC)
}

// timestamp converts an OCIDateTime descriptor into a time. Without a zone,
// the time is labelled UTC.
func (s *ociSession) timestamp(dt unsafe.Pointer, withZone bool) (time.Time, error) {
	var (
		year                 int16
		month, day           uint8
		hour, minute, sec    uint8
		fsec                 uint32
		zoneHour, zoneMinute int8
	)
	if err := s.check("reading the date of a timestamp", ociDateTimeGetDate(s.env, s.err, dt, &year, &month, &day)); err != nil {
		return time.Time{}, err
	}
	if err := s.check("reading the time of a timestamp", ociDateTimeGetTime(s.env, s.err, dt, &hour, &minute, &sec, &fsec)); err != nil {
		return time.Time{}, err
	}
	zone := time.UTC
	if withZone {
		if err := s.check("reading the time zone of a timestamp", ociDateTimeGetTimeZoneOffset(s.env, s.err, dt, &zoneHour, &zoneMinute)); err != nil {
			return time.Time{}, err
		}
		if zoneHour != 0 || zoneMinute != 0 {
			zone = time.FixedZone("", int(zoneHour)*3600+int(zoneMinute)*60)
		}
	}
	return time.Date(int(year), time.Month(month), int(day), int(hour), int(minute), int(sec), int(fsec), zone), nil
}

func (s *ociSession) intervalText(interval unsafe.Pointer) (string, error) {
	buf := make([]byte, 128)
	var n uintptr
	if err := s.check("converting an interval to text", ociIntervalToText(s.env, s.err, interval, 9, 9, &buf[0], uintptr(len(buf)), &n)); err != nil {
		return "", err
	}
	return string(buf[:n]), nil
}

// receiveChunks reads the chunked column values (LOB, LONG, XMLType and
// extended VARCHAR2 columns) that follow l, and stores them in l.New. The
// chunks must be read even when the values are not wanted.
func (s *ociSession) receiveChunks(l *lcr) error {
	type column struct {
		data []byte
		text bool
	}
	cols := map[string]*column{}
	for {
		var (
			name    unsafe.Pointer
			nameLen uint16
			dty     uint16
			colFlag uint64
			csid    uint16
			size    uint32
			data    unsafe.Pointer
			flag    uint64
		)
		if err := s.check("receiving LCR chunk data", ociXStreamOutChunkReceive(s.svc, s.err, &name, &nameLen, &dty, &colFlag, &csid, &size, &data, &flag, ociDefault)); err != nil {
			return err
		}
		if name != nil && nameLen > 0 && s.lobEnabled {
			key := goString(name, int(nameLen))
			c := cols[key]
			if c == nil {
				c = &column{}
				cols[key] = c
			}
			// Every chunk reports the RAW data type. Character data is
			// AL16UTF16, which the column flag shows.
			c.text = c.text || colFlag&(lcrColumnAL16UTF16|lcrColumnNCLOB) != 0
			if size > 0 {
				c.data = append(c.data, unsafe.Slice((*byte)(data), int(size))...)
			}
		}
		if flag&xstreamMoreRowData == 0 {
			break
		}
	}
	if l.New == nil {
		l.New = make(map[string]any, len(cols))
	}
	for name, c := range cols {
		switch {
		case len(c.data) == 0:
			// A NULL LOB arrives as one chunk with no data.
			l.New[name] = nil
		case c.text:
			l.New[name] = decodeUTF16(c.data, false)
		default:
			l.New[name] = c.data
		}
	}
	return nil
}

// SetProcessedLowWatermark tells the outbound server that every transaction
// that committed at or before scn is processed, so that the database can
// release the redo it keeps for them. Call it between batches only.
func (s *ociSession) SetProcessedLowWatermark(scn replication.SCN) error {
	pos, err := s.position(scn)
	if err != nil {
		return err
	}
	return s.check("setting the XStream processed low watermark", ociXStreamOutProcessedLWMSet(s.svc, s.err, bytePtr(pos), uint16(len(pos)), ociDefault))
}

// Close logs off and frees the Oracle client handles. With detach set, it
// first detaches from the outbound server, which is only valid between
// batches.
func (s *ociSession) Close(detach bool) {
	if s.xstreamAttached && detach {
		_ = ociXStreamOutDetach(s.svc, s.err, ociDefault)
	}
	s.xstreamAttached = false
	// Logging off is a round trip, which a connection that is still tied to
	// a receive call rejects as a protocol error. Just drop that connection.
	if s.sessionBegun && (detach || !s.xstreamWasAttached) {
		_ = ociSessionEnd(s.svc, s.err, s.auth, ociDefault)
	}
	s.sessionBegun = false
	if s.serverAttached {
		_ = ociServerDetach(s.srv, s.err, ociDefault)
		s.serverAttached = false
	}
	if s.env != nil {
		// Freeing the environment handle frees its child handles.
		_ = ociHandleFree(s.env, ociHTypeEnv)
		s.env, s.err, s.srv, s.svc, s.auth = nil, nil, nil, nil, nil
	}
}

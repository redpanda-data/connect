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
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

// This file binds the functions of the Oracle Call Interface (OCI) that the
// XStream reader needs. It loads the Oracle client library at run time with
// purego, so the build needs neither cgo nor the Oracle headers. The constants
// and signatures are copied from oci.h, ocidfn.h, orl.h and ocixstream.h of
// Oracle client 23ai, and nothing checks them against those headers: a wrong
// signature fails at run time, not at build time.

// OCI constants.
const (
	ociDefault  = 0
	ociThreaded = 0x1
	ociObject   = 0x2

	ociSuccess         = 0
	ociSuccessWithInfo = 1
	ociStillExecuting  = -3123

	ociHTypeEnv     = 1
	ociHTypeError   = 2
	ociHTypeSvcCtx  = 3
	ociHTypeServer  = 8
	ociHTypeSession = 9

	ociAttrServer             = 6
	ociAttrSession            = 7
	ociAttrUsername           = 22
	ociAttrPassword           = 23
	ociAttrXStreamAckInterval = 350
	ociAttrXStreamIdleTimeout = 351

	ociCredRDBMS = 1

	ociNumberSize     = 22
	ociNumberUnsigned = 0
	ociIndNull        = -1

	// Character set ids.
	csidAL32UTF8  = 873
	csidUTF16     = 1000
	csidAL16UTF16 = 2000

	// Column data types.
	sqltCHR         = 1
	sqltNUM         = 2
	sqltVNU         = 6
	sqltDAT         = 12
	sqltBFLOAT      = 21
	sqltBDOUBLE     = 22
	sqltBIN         = 23
	sqltAFC         = 96
	sqltIBFLOAT     = 100
	sqltIBDOUBLE    = 101
	sqltODT         = 156
	sqltTimestamp   = 187
	sqltTimestampTZ = 188
	sqltIntervalYM  = 189
	sqltIntervalDS  = 190
	sqltTimestampLZ = 232

	// XStream constants.
	lcrTypeRow          = 3
	lcrColumnValueOld   = 0
	lcrColumnValueNew   = 1
	lcrMaxPositionLen   = 64
	lcrIDVersion2       = 2
	xstreamMoreRowData  = 0x1
	lcrColumnLastChunk  = 0x8
	lcrColumnAL16UTF16  = 0x10
	lcrColumnNCLOB      = 0x20
	lcrColumnXMLData    = 0x40
	lcrColumnEmptyLOB   = 0x4
	lcrColumnLOBData    = 0x1
	lcrColumnLongData   = 0x2
	lcrColumn32KData    = 0x400
	defaultLibraryLinux = "libclntsh.so"
	defaultLibraryMacOS = "libclntsh.dylib"
)

// The OCI functions. loadLibrary sets them.
var (
	ociEnvNlsCreate  func(envp *unsafe.Pointer, mode uint32, ctxp, malocfp, ralocfp, mfreefp unsafe.Pointer, xtramem uintptr, usrmempp unsafe.Pointer, charset, ncharset uint16) int32
	ociHandleAlloc   func(parent unsafe.Pointer, hndlpp *unsafe.Pointer, typ uint32, xtramem uintptr, usrmempp unsafe.Pointer) int32
	ociHandleFree    func(hndlp unsafe.Pointer, typ uint32) int32
	ociServerAttach  func(srvhp, errhp unsafe.Pointer, dblink *byte, dblinkLen int32, mode uint32) int32
	ociServerDetach  func(srvhp, errhp unsafe.Pointer, mode uint32) int32
	ociAttrSet       func(trgt unsafe.Pointer, trgtType uint32, attr unsafe.Pointer, size uint32, attrType uint32, errhp unsafe.Pointer) int32
	ociSessionBegin  func(svchp, errhp, usrhp unsafe.Pointer, credt uint32, mode uint32) int32
	ociSessionEnd    func(svchp, errhp, usrhp unsafe.Pointer, mode uint32) int32
	ociErrorGet      func(hndlp unsafe.Pointer, recordno uint32, sqlstate *byte, errcode *int32, buf *byte, bufsiz uint32, typ uint32) int32
	ociNumberToText  func(errhp, number unsafe.Pointer, fmt *byte, fmtLen uint32, nls *byte, nlsLen uint32, bufSize *uint32, buf *byte) int32
	ociNumberToInt   func(errhp, number unsafe.Pointer, rslLen uint32, rslFlag uint32, rsl unsafe.Pointer) int32
	ociNumberFromInt func(errhp, inum unsafe.Pointer, inumLen uint32, inumFlag uint32, number unsafe.Pointer) int32

	ociDateTimeGetDate           func(hndl, errhp, datetime unsafe.Pointer, year *int16, month, day *uint8) int32
	ociDateTimeGetTime           func(hndl, errhp, datetime unsafe.Pointer, hour, minute, sec *uint8, fsec *uint32) int32
	ociDateTimeGetTimeZoneOffset func(hndl, errhp, datetime unsafe.Pointer, hour, minute *int8) int32
	ociIntervalToText            func(hndl, errhp, interval unsafe.Pointer, lfprec, fsprec uint8, buf *byte, bufLen uintptr, resultLen *uintptr) int32

	ociXStreamOutAttach          func(svchp, errhp unsafe.Pointer, name *byte, nameLen uint16, lastPos *byte, lastPosLen uint16, mode uint32) int32
	ociXStreamOutDetach          func(svchp, errhp unsafe.Pointer, mode uint32) int32
	ociXStreamOutLCRReceive      func(svchp, errhp unsafe.Pointer, lcrp *unsafe.Pointer, lcrtype *uint8, flag *uint64, lwm *byte, lwmLen *uint16, mode uint32) int32
	ociXStreamOutChunkReceive    func(svchp, errhp unsafe.Pointer, colName *unsafe.Pointer, colNameLen *uint16, colDty *uint16, colFlag *uint64, colCsid *uint16, chunkBytes *uint32, chunkData *unsafe.Pointer, flag *uint64, mode uint32) int32
	ociXStreamOutProcessedLWMSet func(svchp, errhp unsafe.Pointer, pos *byte, posLen uint16, mode uint32) int32
	ociLCRSCNsFromPosition       func(svchp, errhp unsafe.Pointer, pos *byte, posLen uint16, scn, commitSCN unsafe.Pointer, mode uint32) int32
	ociLCRSCNToPosition2         func(svchp, errhp unsafe.Pointer, pos *byte, posLen *uint16, scn unsafe.Pointer, version uint8, mode uint32) int32
	ociLCRHeaderGet              func(svchp, errhp unsafe.Pointer,
		srcDB *unsafe.Pointer, srcDBLen *uint16, cmd *unsafe.Pointer, cmdLen *uint16,
		owner *unsafe.Pointer, ownerLen *uint16, oname *unsafe.Pointer, onameLen *uint16,
		tag *unsafe.Pointer, tagLen *uint16, txid *unsafe.Pointer, txidLen *uint16,
		srcTime unsafe.Pointer, oldCols, newCols *uint16, pos *unsafe.Pointer, posLen *uint16,
		flag *uint64, lcr unsafe.Pointer, mode uint32) int32
	ociLCRAttributesGet func(svchp, errhp unsafe.Pointer, numAttrs *uint16, names *unsafe.Pointer, nameLens *uint16,
		dtyps *uint16, values *unsafe.Pointer, inds *int16, alens *uint16, lcr unsafe.Pointer, arraySize uint16, mode uint32) int32
	ociLCRRowColumnInfoGet func(svchp, errhp unsafe.Pointer, valueType uint16, numCols *uint16,
		names *unsafe.Pointer, nameLens *uint16, dtyps *uint16, values *unsafe.Pointer,
		inds *int16, alens *uint16, csetf *uint8, flags *uint64, csids *uint16,
		lcr unsafe.Pointer, arraySize uint16, mode uint32) int32
)

var library struct {
	once sync.Once
	err  error
}

// loadLibrary loads the Oracle client library and binds the OCI functions.
// The process loads the library once: the path of the first call wins.
func loadLibrary(path string) error {
	library.once.Do(func() {
		library.err = bindLibrary(path)
	})
	return library.err
}

func bindLibrary(path string) error {
	if path == "" {
		path = defaultLibraryLinux
		if runtime.GOOS == "darwin" {
			path = defaultLibraryMacOS
		}
	}
	handle, err := purego.Dlopen(path, purego.RTLD_NOW|purego.RTLD_GLOBAL)
	if err != nil {
		return fmt.Errorf("loading the Oracle client library %q (install Oracle Instant Client, and either add it to the library search path or set client_library_path): %w", path, err)
	}
	for _, fn := range []struct {
		name string
		ptr  any
	}{
		{"OCIEnvNlsCreate", &ociEnvNlsCreate},
		{"OCIHandleAlloc", &ociHandleAlloc},
		{"OCIHandleFree", &ociHandleFree},
		{"OCIServerAttach", &ociServerAttach},
		{"OCIServerDetach", &ociServerDetach},
		{"OCIAttrSet", &ociAttrSet},
		{"OCISessionBegin", &ociSessionBegin},
		{"OCISessionEnd", &ociSessionEnd},
		{"OCIErrorGet", &ociErrorGet},
		{"OCINumberToText", &ociNumberToText},
		{"OCINumberToInt", &ociNumberToInt},
		{"OCINumberFromInt", &ociNumberFromInt},
		{"OCIDateTimeGetDate", &ociDateTimeGetDate},
		{"OCIDateTimeGetTime", &ociDateTimeGetTime},
		{"OCIDateTimeGetTimeZoneOffset", &ociDateTimeGetTimeZoneOffset},
		{"OCIIntervalToText", &ociIntervalToText},
		{"OCIXStreamOutAttach", &ociXStreamOutAttach},
		{"OCIXStreamOutDetach", &ociXStreamOutDetach},
		{"OCIXStreamOutLCRReceive", &ociXStreamOutLCRReceive},
		{"OCIXStreamOutChunkReceive", &ociXStreamOutChunkReceive},
		{"OCIXStreamOutProcessedLWMSet", &ociXStreamOutProcessedLWMSet},
		{"OCILCRSCNsFromPosition", &ociLCRSCNsFromPosition},
		{"OCILCRSCNToPosition2", &ociLCRSCNToPosition2},
		{"OCILCRHeaderGet", &ociLCRHeaderGet},
		{"OCILCRRowColumnInfoGet", &ociLCRRowColumnInfoGet},
		{"OCILCRAttributesGet", &ociLCRAttributesGet},
	} {
		addr, err := purego.Dlsym(handle, fn.name)
		if err != nil {
			return fmt.Errorf("the Oracle client library %q does not export %s, which XStream needs: %w", path, fn.name, err)
		}
		purego.RegisterFunc(fn.ptr, addr)
	}
	return nil
}

// Available reports whether the Oracle client library can be loaded, and why
// not when it cannot.
func Available(clientLibraryPath string) error {
	return loadLibrary(clientLibraryPath)
}

// goBytes copies n bytes out of memory the Oracle client owns.
func goBytes(p unsafe.Pointer, n int) []byte {
	if p == nil || n <= 0 {
		return nil
	}
	out := make([]byte, n)
	copy(out, unsafe.Slice((*byte)(p), n))
	return out
}

// goString copies an n byte string out of memory the Oracle client owns.
func goString(p unsafe.Pointer, n int) string {
	if p == nil || n <= 0 {
		return ""
	}
	return string(unsafe.Slice((*byte)(p), n))
}

// bytePtr returns a pointer to the first byte of b, or nil when b is empty.
func bytePtr(b []byte) *byte {
	if len(b) == 0 {
		return nil
	}
	return &b[0]
}

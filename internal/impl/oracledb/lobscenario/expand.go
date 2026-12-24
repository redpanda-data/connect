// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package lobscenario

import (
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var (
	clobBlocksRe = regexp.MustCompile(`^blocks\('([a-z])',\s*(\d+)\)`)
	clobRunRe    = regexp.MustCompile(`^(\d+)x'`)
	blobBlocksRe = regexp.MustCompile(`^blocks\(0x([0-9a-fA-F]{2}),\s*(\d+)\)$`)
	blobRunRe    = regexp.MustCompile(`^(\d+)x([0-9a-fA-F]{2})$`)
)

// maxExpand bounds a bind value, to catch a typo in a count.
const maxExpand = 8 << 20

// ExpandCLOB is the inverse of CompactLOB: it reads the compact notation of a
// text value and returns the value. A value is one or more of these, joined
// with "+": 'text' (with \\ and \' as escapes), NxC for N copies of the quoted
// text C, and blocks('a', N) for the value of blk(k, N) whose first letter is
// a. Text without any of this is not accepted, so a typo is not read as
// a value.
func ExpandCLOB(s string) (string, error) {
	var out strings.Builder
	rest := strings.TrimSpace(s)
	if rest == "" {
		return "", errors.New("empty value")
	}
	for {
		var n int
		switch {
		case clobBlocksRe.MatchString(rest):
			m := clobBlocksRe.FindStringSubmatch(rest)
			total, _ := strconv.Atoi(m[2])
			if total > maxExpand {
				return "", fmt.Errorf("value of %d characters is too large", total)
			}
			for i := range total {
				out.WriteByte('a' + (m[1][0]-'a'+byte(i/250))%26)
			}
			n = len(m[0])
		case clobRunRe.MatchString(rest):
			m := clobRunRe.FindStringSubmatch(rest)
			count, _ := strconv.Atoi(m[1])
			text, used, err := unquote(rest[len(m[1])+1:])
			if err != nil {
				return "", err
			}
			if count*len(text) > maxExpand {
				return "", fmt.Errorf("value of %d characters is too large", count*len(text))
			}
			out.WriteString(strings.Repeat(text, count))
			n = len(m[1]) + 1 + used
		case strings.HasPrefix(rest, "'"):
			text, used, err := unquote(rest)
			if err != nil {
				return "", err
			}
			out.WriteString(text)
			n = used
		default:
			return "", fmt.Errorf("cannot read %.30q as 'text', NxC or blocks('a', N)", rest)
		}
		rest = strings.TrimSpace(rest[n:])
		if rest == "" {
			return out.String(), nil
		}
		if !strings.HasPrefix(rest, "+") {
			return "", fmt.Errorf("expected + before %.30q", rest)
		}
		rest = strings.TrimSpace(rest[1:])
	}
}

// unquote reads the single quoted text at the start of s and returns it and the
// number of bytes it took, quotes included.
func unquote(s string) (text string, used int, err error) {
	var sb strings.Builder
	for i := 1; i < len(s); i++ {
		switch s[i] {
		case '\\':
			if i+1 >= len(s) {
				return "", 0, fmt.Errorf("dangling backslash in %.30q", s)
			}
			i++
			sb.WriteByte(s[i])
		case '\'':
			return sb.String(), i + 1, nil
		default:
			sb.WriteByte(s[i])
		}
	}
	return "", 0, fmt.Errorf("unterminated quote in %.30q", s)
}

// ExpandBLOB is the inverse of CompactBLOB: a value is one or more of these,
// joined with " + ": NxHH for N copies of a byte, blocks(0x36, N) for the value
// of blkb(k, N) whose first byte is 0x36, and a string of hex digits for bytes.
func ExpandBLOB(s string) ([]byte, error) {
	var out []byte
	if strings.TrimSpace(s) == "" {
		return nil, errors.New("empty value")
	}
	for seg := range strings.SplitSeq(s, "+") {
		seg = strings.TrimSpace(seg)
		switch {
		case blobBlocksRe.MatchString(seg):
			m := blobBlocksRe.FindStringSubmatch(seg)
			first, _ := strconv.ParseUint(m[1], 16, 8)
			total, _ := strconv.Atoi(m[2])
			if total > maxExpand {
				return nil, fmt.Errorf("value of %d bytes is too large", total)
			}
			for i := range total {
				out = append(out, byte(first)+byte(53*(i/250)))
			}
		case blobRunRe.MatchString(seg):
			m := blobRunRe.FindStringSubmatch(seg)
			count, _ := strconv.Atoi(m[1])
			b, _ := strconv.ParseUint(m[2], 16, 8)
			if count > maxExpand {
				return nil, fmt.Errorf("value of %d bytes is too large", count)
			}
			for range count {
				out = append(out, byte(b))
			}
		default:
			b, err := hex.DecodeString(seg)
			if err != nil || len(b) == 0 {
				return nil, fmt.Errorf("cannot read %.30q as NxHH, blocks(0x36, N) or hex", seg)
			}
			out = append(out, b...)
		}
	}
	return out, nil
}

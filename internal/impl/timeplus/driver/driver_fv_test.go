// Copyright 2026 Redpanda Data, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package driver

import (
	"context"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
)

// fvConn is a database/sql driver whose query gives the columns cols and then
// the rows vals, then the error err (io.EOF for the end of the rows).
type fvConn struct {
	cols []string
	vals [][]sqldriver.Value
	err  error
}

func (c *fvConn) Open(string) (sqldriver.Conn, error) { return c, nil }
func (*fvConn) Prepare(string) (sqldriver.Stmt, error) {
	return nil, errors.New("not supported")
}
func (*fvConn) Close() error                 { return nil }
func (*fvConn) Begin() (sqldriver.Tx, error) { return nil, errors.New("not supported") }
func (c *fvConn) QueryContext(context.Context, string, []sqldriver.NamedValue) (sqldriver.Rows, error) {
	return &fvRows{c: c}, nil
}

type fvRows struct {
	c *fvConn
	i int
}

func (r *fvRows) Columns() []string { return r.c.cols }
func (*fvRows) Close() error        { return nil }
func (r *fvRows) Next(dest []sqldriver.Value) error {
	if r.i < len(r.c.vals) {
		copy(dest, r.c.vals[r.i])
		r.i++
		return nil
	}
	return r.c.err
}

type connector struct{ c *fvConn }

func (c connector) Connect(context.Context) (sqldriver.Conn, error) { return c.c, nil }
func (c connector) Driver() sqldriver.Driver                        { return c.c }

// TestFV_Finding_K297: Close of a driver whose query did not start (Run
// failed, or was not called) does not panic.
func TestFV_Finding_K297(t *testing.T) {
	d := &driver{conn: sql.OpenDB(connector{&fvConn{}})}
	assert.NotPanics(t, func() { _ = d.Close(t.Context()) })
}

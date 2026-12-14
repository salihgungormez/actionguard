package postgres

import (
	"context"
	"database/sql/driver"
	"errors"
	"github.com/lib/pq"
	"io"
	"net"
)

// validationResultV2 is used only before Commit. SQL/transport/cancellation
// failures are not semantic mismatches. In particular 40001/40P01 must retain
// their complete-transaction retry classification and SQLSTATE.
func validationResultV2(err error, mismatch string) Result {
	var pe *pq.Error
	var ne net.Error
	if errors.As(err, &pe) || errors.As(err, &ne) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, driver.ErrBadConn) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return errorResult(err, false)
	}
	return Result{Status: Infrastructure, Code: mismatch}
}

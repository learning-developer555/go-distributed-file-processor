package processor

import (
	"errors"
	"fmt"
)

var ErrPermanentProcessing = errors.New(
	"permanent processing failure",
)

func PermanentError(err error) error {

	return fmt.Errorf(
		"%w: %w",
		ErrPermanentProcessing,
		err,
	)
}

func IsPermanentError(err error) bool {

	return errors.Is(
		err,
		ErrPermanentProcessing,
	)
}

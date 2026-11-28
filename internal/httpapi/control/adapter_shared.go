package control

import (
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func transportBadRequest(detail string) error {
	return &controlsvc.ControlError{
		Code:       controlsvc.ErrCodeBadRequest,
		StatusHint: 400,
		Title:      "Bad Request",
		Detail:     detail,
	}
}

func revisionETag(revision int64) *string {
	if revision < 1 {
		return nil
	}
	etag := domain.ETag(revision)
	return &etag
}

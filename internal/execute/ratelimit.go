package execute

import (
	"fmt"
	"regexp"
	"time"
)

const RetryWindow = 6 * time.Hour

var rateLimit = regexp.MustCompile(`VolumeModificationRateExceeded|6 hours`)

func IsRateLimit(msg string) bool { return rateLimit.MatchString(msg) }

// ErrRateLimited reports a cloud volume-modification rate limit on a PVC.
type ErrRateLimited struct {
	PVC         string
	RequestedAt time.Time
	RetryAfter  time.Time
	Message     string
}

func (e *ErrRateLimited) Error() string {
	return fmt.Sprintf("pvc/%s: volume modification rate limited, retry after %s: %s",
		e.PVC, e.RetryAfter.UTC().Format(time.RFC3339), e.Message)
}

package definition

import "fmt"

const (
	ExecutionDurationSuffix = "execution-duration"
)

// ExecutionDurationAnnotationKey returns the annotation key for execution duration.
func ExecutionDurationAnnotationKey(userID string) string {
	return fmt.Sprintf("%s/%s", userID, ExecutionDurationSuffix)
}

package memory

import "regexp"

var handlePattern = regexp.MustCompile(`^[a-z0-9_]{3,32}$`)

func ValidHandle(value string) bool { return handlePattern.MatchString(value) }

package servicehttp

import "net/url"

// OwnedResourceURL adds the routing owner to a relative resource path. The
// recipient must still pass the endpoint's ordinary access checks.
func OwnedResourceURL(path, owner string) string {
	return path + "?owner_id=" + url.QueryEscape(owner)
}

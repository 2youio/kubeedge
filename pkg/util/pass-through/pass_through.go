package passthrough

import (
	pathpkg "path"
	"slices"
	"strings"
)

// OpenAPI is left out: clients ask for it in protobuf, which MetaServer does not
// serve, and the v3 documents live under paths that are not passed through.
var commonDiscoveryPaths = []string{"/api", "/apis", "/version", "/healthz", "/livez", "/readyz"}

// isDiscoveryPath determines whether the uri is a Kubernetes API discovery path:
// a non-resource request for the API server's version, health, groups and resources.
func isDiscoveryPath(path string) bool {
	// Normalize path by removing one trailing slash
	path = strings.TrimSuffix(path, "/")
	if path == "" {
		return false
	}
	// Dot segments, repeated slashes or a relative path would let "/apis/../metrics"
	// match here, and cloudcore cleans the path before it sends the request.
	if !strings.HasPrefix(path, "/") || pathpkg.Clean(path) != path {
		return false
	}

	// Exact match for common discovery paths
	if slices.Contains(commonDiscoveryPaths, path) {
		return true
	}

	parts := strings.Split(path, "/")
	// path starts with /, so parts[0] is always empty
	// /api/v1 -> ["", "api", "v1"] (len 3)
	// /apis/group/version -> ["", "apis", "group", "version"] (len 4)

	// Need at least 3 parts (empty, api|apis, resource/version)
	if len(parts) < 3 {
		return false
	}

	// Match /api/v1 or /api/v1beta1
	if parts[1] == "api" && len(parts) == 3 {
		return true
	}

	// Match /apis/<group> or /apis/<group>/<version>
	if parts[1] == "apis" && (len(parts) == 3 || len(parts) == 4) {
		return true
	}

	return false
}

// IsPassThroughPath determining whether the uri can be passed through
func IsPassThroughPath(path, verb string) bool {
	// Only GET requests can be passed through for discovery paths
	if verb != "get" {
		return false
	}

	// Use the same discovery path logic as IsDiscoveryPath
	return isDiscoveryPath(path)
}

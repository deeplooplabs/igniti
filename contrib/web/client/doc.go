// Package client builds composable HTTP clients using the standard net/http API.
//
// New clones the supplied *http.Client and never changes the caller's client or
// global HTTP defaults. Retry and circuit breaking are disabled unless an
// option is supplied. A retry policy also requires each request context to be
// explicitly marked with RetrySafe; this is a caller assertion that replaying
// that operation is safe. Request bodies are replayed only when GetBody is
// available. The returned *http.Client and its transport remain caller-owned.
package client

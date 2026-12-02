//go:build !unix

package relay

// Set is a no-op where flock is unavailable.
func (r *LiveRegistry) Set([]string) error { return nil }

// Close is a no-op where flock is unavailable.
func (r *LiveRegistry) Close() error { return nil }

// Active returns an empty set where flock is unavailable.
func (r *LiveRegistry) Active() map[string]bool { return map[string]bool{} }

func tryLockFile(string) (func(), bool, error) { return func() {}, true, nil }

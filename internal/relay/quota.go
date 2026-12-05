package relay

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

// Quota errors. When the model quota is used up, the kernel says so as
// assistant text in its own words (usageLimitPrefix, from its
// quota_errors.py) and ends the turn successfully; the turn guard fails such
// turns like other kernel error text. In a long session the kernel can
// instead end the turn with no output at all (or go silent), recording the
// backend's 429 only in the conversation store, e.g.
//
//	agent executor error: Error 429, Message: Individual quota reached. ...
//	metadata:map[model:gemini-4-hydrogen-high quotaResetDelay:94h17m13s
//	quotaResetTimeStamp:2026-12-08T06:30:57Z ...]
//
// StoredQuotaError finds such a record so the failed turn can say why, in the
// kernel's wording, which clients (such as a Paseo quota-resume plugin) can
// parse for the reset time.

// usageLimitPrefix starts the assistant text the kernel emits when the quota
// is used up: "Usage Limit Reached\n\nYou have reached your current quota for
// this period. Your limit will reset in 2 days, 12 hours." The kernel sends it
// in one chunk; matching heading and sentence together keeps model text that
// merely opens with the heading from failing its turn.
const usageLimitPrefix = "Usage Limit Reached\n\nYou have reached your current quota for this period."

// quotaMessage words a quota error like the kernel's quota_errors.py.
func quotaMessage(reset time.Time) string {
	// The kernel's absolute form has minutes only; round up so a client that
	// resumes at that time is not early.
	if r := reset.UTC().Truncate(time.Minute); r.Before(reset) {
		reset = r.Add(time.Minute)
	}
	return usageLimitPrefix + " Your limit will reset on " +
		reset.UTC().Format("Jan 2, 2006 15:04") + " UTC."
}

var quotaResetRe = regexp.MustCompile(`quotaResetTimeStamp:(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z)`)

// quotaScanChunk is how much of a store file is read at a time.
var quotaScanChunk = 1 << 20

// StoredQuotaError looks in the kernel's conversation store (dir) for a
// quota error recorded for session whose reset is still ahead of now, and
// returns it in the kernel's wording, or "" if there is none. The store is
// SQLite; rather than parse it, the database and its write-ahead log are
// scanned for the backend's reset timestamp.
func StoredQuotaError(dir, session string, now time.Time) string {
	if !safeID.MatchString(session) {
		return ""
	}
	base := filepath.Join(dir, session+".db")
	var latest time.Time
	for _, p := range []string{base, base + "-wal"} {
		if t, err := latestQuotaReset(p); err == nil && t.After(latest) {
			latest = t
		}
	}
	if !latest.After(now) {
		return ""
	}
	return quotaMessage(latest)
}

// latestQuotaReset returns the latest quotaResetTimeStamp in a file.
func latestQuotaReset(path string) (time.Time, error) {
	f, err := os.Open(path)
	if err != nil {
		return time.Time{}, err
	}
	defer f.Close()
	const overlap = 128 // longer than a match, so none is split between reads
	buf := make([]byte, overlap+quotaScanChunk)
	var latest time.Time
	carry := 0
	for {
		n, err := io.ReadFull(f, buf[carry:carry+quotaScanChunk])
		data := buf[:carry+n]
		if bytes.Contains(data, []byte("quotaResetTimeStamp:")) {
			for _, m := range quotaResetRe.FindAllSubmatch(data, -1) {
				if t, err := time.Parse(time.RFC3339Nano, string(m[1])); err == nil && t.After(latest) {
					latest = t
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return latest, nil
			}
			return latest, err
		}
		carry = min(overlap, len(data))
		copy(buf, data[len(data)-carry:])
	}
}

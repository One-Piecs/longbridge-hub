package historyapi

import (
	"strings"
	"testing"

	"github.com/One-Piecs/longbridge-hub/v3/storage"
)

func TestExpiredCursorHTTP(t *testing.T) {
	f := cursorFixture{events: func(storage.Dataset, *storage.EventCursor) (storage.EventPage, error) {
		return storage.EventPage{}, storage.ErrCursorExpired
	}, snap: func(storage.Dataset, *storage.SnapshotCursor) (storage.SnapshotPage, error) {
		return storage.SnapshotPage{}, storage.ErrCursorExpired
	}}
	h := handler(t, f, nil)
	for _, p := range []string{streamPath, strings.Replace(streamPath, "revision-stream", "revisions", 1), strings.Replace(streamPath, "revision-stream", "snapshot", 1) + "&from=10&to=30"} {
		w := call(h, "GET", p, "", cfg.Token)
		if w.Code != 409 || !strings.Contains(w.Body.String(), `"error":"resync_required"`) {
			t.Fatal(p, w.Code, w.Body)
		}
	}
}

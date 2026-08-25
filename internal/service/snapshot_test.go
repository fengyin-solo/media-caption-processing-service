package service

import (
	"testing"

	"captionsvc/internal/model"
	"captionsvc/internal/store"
)

func TestSnapshotDoesNotChangeAfterStoreUpdate(t *testing.T) {
	snapshots := store.NewSnapshotStore()
	snapshots.Put(&model.Track{ID: "track-a", Language: "en", Segments: []model.Segment{{Text: "hello"}}})
	svc := NewSnapshotService(snapshots)
	view := svc.Capture()
	if err := snapshots.UpdateLanguage("track-a", "fr"); err != nil {
		t.Fatalf("caption language update failed: %v", err)
	}
	view[0].Segments[0].Text = "changed by caller"
	if view[0].Language != "en" {
		t.Fatalf("captured caption language changed after store update: %q", view[0].Language)
	}
	fresh := svc.Capture()
	if fresh[0].Segments[0].Text != "hello" {
		t.Fatalf("caller mutation leaked back into caption store: %+v", fresh[0].Segments)
	}
}

package service

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRunStreamCloseAndMessagePageAfterEventID(t *testing.T) {
	var nilStream *RunStream
	nilStream.Close()

	noFn := &RunStream{}
	noFn.Close()

	closed := false
	s := NewRunStream("s1", "r1", nil, func() { closed = true })
	s.Close()
	if !closed {
		t.Fatal("expected Close to invoke closeFn")
	}

	zero := int64(0)
	withZero, err := json.Marshal(MessagePage{
		SessionID:    "s1",
		ActiveRunID:  "r1",
		AfterEventID: &zero,
		Messages:     []MessageItem{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(withZero), `"after_event_id":0`) {
		t.Fatalf("expected after_event_id:0 to be preserved when non-nil, got %s", withZero)
	}

	withoutRun, err := json.Marshal(MessagePage{
		SessionID: "s1",
		Messages:  []MessageItem{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(withoutRun), `"after_event_id"`) {
		t.Fatalf("expected nil after_event_id to be omitted, got %s", withoutRun)
	}
}

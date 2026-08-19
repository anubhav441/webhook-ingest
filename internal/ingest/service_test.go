package ingest_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/testutil"
)

// eventJSON builds a well-formed call-completion payload.
func eventJSON(eventID, callID, accountID string) string {
	return fmt.Sprintf(`{
	  "event_id":      %q,
	  "call_id":       %q,
	  "account_id":    %q,
	  "status":        "completed",
	  "duration_sec":  143,
	  "recording_url": "https://recordings.example.com/%s.wav",
	  "occurred_at":   "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID, callID)
}

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestWebhookStoresEventAndCall(t *testing.T) {
	srv, st, _ := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	exists, err := st.EventExists(ctx, eventID)
	if err != nil {
		t.Fatalf("EventExists: %v", err)
	}
	if !exists {
		t.Fatal("expected the event to be stored")
	}

	var gotAccount string
	row := st.Pool().QueryRow(ctx, `SELECT account_id FROM calls WHERE call_id = $1`, callID)
	if err := row.Scan(&gotAccount); err != nil {
		t.Fatalf("expected a call record for %s: %v", callID, err)
	}
	if gotAccount != accountID {
		t.Fatalf("call belongs to %q, want %q", gotAccount, accountID)
	}
}

func TestDuplicateDeliveryIsIgnored(t *testing.T) {
	srv, st, _ := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)
	for i := 0; i < 3; i++ {
		if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
			t.Fatalf("delivery %d: got %d, want 200", i, resp.StatusCode)
		}
	}

	var n int
	row := st.Pool().QueryRow(ctx, `SELECT count(*) FROM events WHERE event_id = $1`, eventID)
	if err := row.Scan(&n); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n != 1 {
		t.Fatalf("stored %d copies of %s, want 1", n, eventID)
	}
}

func TestConcurrentDuplicateDeliveryIsProcessedOnce(t *testing.T) {
	srv, st, _ := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	const deliveries = 50

	var wg sync.WaitGroup
	errCh := make(chan error, deliveries)

	client := &http.Client{}

	for i := 0; i < deliveries; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()

			resp, err := client.Post(
				srv.URL+"/webhooks/calls",
				"application/json",
				strings.NewReader(body),
			)
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()

			if resp.StatusCode != http.StatusOK {
				errCh <- fmt.Errorf(
					"got status %d, want 200",
					resp.StatusCode,
				)
			}
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}

	// The same event was delivered 50 times concurrently.
	// It must still be stored only once.
	var eventCount int

	err := st.Pool().QueryRow(
		ctx,
		`SELECT count(*)
		 FROM events
		 WHERE event_id = $1`,
		eventID,
	).Scan(&eventCount)

	if err != nil {
		t.Fatalf("count events: %v", err)
	}

	if eventCount != 1 {
		t.Fatalf(
			"stored %d copies of event %s, want 1",
			eventCount,
			eventID,
		)
	}

	// Account statistics must also be updated only once.
	var callCount int64
	var totalDuration int64

	err = st.Pool().QueryRow(
		ctx,
		`SELECT call_count, total_duration_sec
		 FROM account_stats
		 WHERE account_id = $1`,
		accountID,
	).Scan(&callCount, &totalDuration)

	if err != nil {
		t.Fatalf("read account stats: %v", err)
	}

	if callCount != 1 {
		t.Fatalf(
			"call_count = %d, want 1",
			callCount,
		)
	}

	if totalDuration != 143 {
		t.Fatalf(
			"total_duration_sec = %d, want 143",
			totalDuration,
		)
	}
}

func TestRecordingIsProcessedAfterWebhook(t *testing.T) {
	srv, st, _ := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	body := eventJSON(eventID, callID, accountID)

	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	// Give the asynchronous recording worker enough time to finish.
	time.Sleep(100 * time.Millisecond)

	var processed bool
	err := st.Pool().QueryRow(
		ctx,
		`SELECT recording_processed
		 FROM calls
		 WHERE call_id = $1`,
		callID,
	).Scan(&processed)

	if err != nil {
		t.Fatalf("read recording_processed: %v", err)
	}

	if !processed {
		t.Fatal("recording was not marked as processed")
	}
}

func TestRecoverPendingRecordings(t *testing.T) {
	_, st, svc := testutil.NewServer(t)
	_, callID, accountID := testutil.IDs(t, st)
	ctx := context.Background()

	_, err := st.Pool().Exec(
		ctx,
		`INSERT INTO calls
			(call_id, account_id, status, duration_sec, recording_url, recording_processed)
		 VALUES ($1, $2, $3, $4, $5, FALSE)`,
		callID,
		accountID,
		"completed",
		143,
		"https://recordings.example.com/recovery.wav",
	)
	if err != nil {
		t.Fatalf("insert pending call: %v", err)
	}

	if err := svc.RecoverPendingRecordings(ctx); err != nil {
		t.Fatalf("RecoverPendingRecordings: %v", err)
	}

	var processed bool
	err = st.Pool().QueryRow(
		ctx,
		`SELECT recording_processed
		 FROM calls
		 WHERE call_id = $1`,
		callID,
	).Scan(&processed)

	if err != nil {
		t.Fatalf("read recording_processed: %v", err)
	}

	if !processed {
		t.Fatal("pending recording was not recovered")
	}
}

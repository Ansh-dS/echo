package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github/Ansh-dS/echo/internal/queue"
)

// PushLiveTaskUpdatesToBrowser pushes live progress updates for GET /tasks/{id}/events over Server-Sent Events (SSE).
func (s *Server) PushLiveTaskUpdatesToBrowser(w http.ResponseWriter, r *http.Request) {
	// 1. Validate the target task ID and verify the response writer supports SSE flushing
	taskID := extractIDFromPath(r)
	if taskID == "" {
		writeJSONError(w, http.StatusBadRequest, "task id is required")
		return
	}

	liveStreamFlusher, supportsStreaming := w.(http.Flusher)
	if !supportsStreaming {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported by server")
		return
	}

	// 2. Configure SSE headers of 'w' and send the initial connection confirmation update
	configureSSEHeaders(w)
	sendUpdateToBrowser(w, liveStreamFlusher, queue.TaskUpdateToBrowser{
		Type:      "connected",
		TaskID:    taskID,
		Data:      "SSE connection established",
		Timestamp: time.Now().UTC(),
	})

	// 3. Subscribe to live Redis Pub/Sub BEFORE replaying the Stream so no updates are lost in between.
	clientCtx := r.Context()
	redisSubscription := s.queue.SubscribeToRedisChannelForTaskUpdates(clientCtx, taskID)
	if redisSubscription != nil {
		defer redisSubscription.Close()
	}

	// Edge case: even on first connect (empty Last-Event-ID), replay from the start of the Stream
	// in case the worker already published early updates (e.g. "running") before SSE connected.
	lastSentID, alreadyDone := s.replayMissedUpdates(clientCtx, w, liveStreamFlusher, r, taskID)
	if alreadyDone {
		return
	}

	// 4. Parse incoming Redis messages in the background and stream them until done or disconnect
	liveUpdates := readTaskUpdatesFromRedis(clientCtx, redisSubscription)
	streamLiveUpdates(clientCtx, w, liveStreamFlusher, taskID, lastSentID, liveUpdates)
}

func configureSSEHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
}

func extractLastUpdateID(r *http.Request) string {
	if lastUpdateID := r.Header.Get("Last-Event-ID"); lastUpdateID != "" {
		return lastUpdateID
	}
	return r.URL.Query().Get("last_event_id")
}

func (s *Server) replayMissedUpdates(
	ctx context.Context,
	w http.ResponseWriter,
	liveStreamFlusher http.Flusher,
	r *http.Request,
	taskID string,
) (string, bool) {
	lastUpdateID := extractLastUpdateID(r)
	missedUpdates, err := s.queue.GetUpdatesAfterLastUpdateID(ctx, taskID, lastUpdateID)
	if err != nil {
		return "", false
	}

	lastSentID := ""
	for _, missedUpdate := range missedUpdates {
		sendUpdateToBrowser(w, liveStreamFlusher, missedUpdate)
		if missedUpdate.LastUpdateID != "" {
			lastSentID = missedUpdate.LastUpdateID
		}
		if missedUpdate.Type == "done" {
			return lastSentID, true
		}
	}
	return lastSentID, false
}

func streamLiveUpdates(
	ctx context.Context,
	w http.ResponseWriter,
	liveStreamFlusher http.Flusher,
	taskID string,
	lastSentID string,
	liveUpdates <-chan *queue.TaskUpdateToBrowser,
) {
	// Keep idle connections alive with a 15-second SSE heartbeat comment
	keepAliveTicker := time.NewTicker(15 * time.Second)
	defer keepAliveTicker.Stop()

	// Forward decoded updates, send 15s keep-alive heartbeats, or exit on client disconnect
	for {
		select {
		case <-ctx.Done():
			slog.Debug("client closed SSE stream", "task_id", taskID)
			return

		case taskUpdate, channelOpen := <-liveUpdates:
			if !channelOpen {
				return
			}
			if taskUpdate == nil || shouldSkipDuplicateUpdate(taskUpdate, lastSentID) {
				continue
			}
			sendUpdateToBrowser(w, liveStreamFlusher, *taskUpdate)
			if taskUpdate.Type == "done" {
				return
			}

		case <-keepAliveTicker.C:
			_, _ = fmt.Fprintf(w, ": heartbeat\n\n")
			liveStreamFlusher.Flush()
		}
	}
}

// shouldSkipDuplicateUpdate filters out Pub/Sub updates already sent during Stream replay.
// Edge case: an update published between Subscribe and XRange arrives in both places.
func shouldSkipDuplicateUpdate(taskUpdate *queue.TaskUpdateToBrowser, lastSentID string) bool {
	if lastSentID == "" || taskUpdate.LastUpdateID == "" {
		return false
	}
	return isStreamIDAtOrBefore(taskUpdate.LastUpdateID, lastSentID)
}

// readTaskUpdatesFromRedis reads raw JSON messages from Redis Pub/Sub and forwards decoded updates.
func readTaskUpdatesFromRedis(ctx context.Context, subscription *redis.PubSub) <-chan *queue.TaskUpdateToBrowser {
	liveUpdates := make(chan *queue.TaskUpdateToBrowser, 32)
	if subscription == nil {
		close(liveUpdates)
		return liveUpdates
	}

	redisMessages := subscription.Channel()
	go func() {
		defer close(liveUpdates)

		// Continuously read raw Redis Pub/Sub messages, unmarshal JSON, and push to liveUpdates until closed
		for {
			select {
			case <-ctx.Done():
				return

			case redisMessage, channelOpen := <-redisMessages:
				if !channelOpen {
					return
				}
				
				var decodedUpdate queue.TaskUpdateToBrowser

				if err := json.Unmarshal([]byte(redisMessage.Payload), &decodedUpdate); err == nil {
					select {
					case liveUpdates <- &decodedUpdate:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()

	return liveUpdates
}

// sendUpdateToBrowser serializes and flushes a task update to the HTTP response writer.
func sendUpdateToBrowser(w http.ResponseWriter, liveStreamFlusher http.Flusher, taskUpdate queue.TaskUpdateToBrowser) {
	updateJSON, err := json.Marshal(taskUpdate)
	if err != nil {
		return
	}

	if taskUpdate.LastUpdateID != "" {
		_, _ = fmt.Fprintf(w, "id: %s\n", taskUpdate.LastUpdateID)
	}

	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", taskUpdate.Type, updateJSON)
	liveStreamFlusher.Flush()
}

// isStreamIDAtOrBefore compares two Redis Stream IDs ("<ms>-<seq>") numerically.
func isStreamIDAtOrBefore(id string, cutoff string) bool {
	msA, seqA, okA := parseRedisStreamID(id)
	msB, seqB, okB := parseRedisStreamID(cutoff)
	if !okA || !okB {
		return id <= cutoff
	}
	if msA != msB {
		return msA < msB
	}
	return seqA <= seqB
}

func parseRedisStreamID(id string) (int64, int64, bool) {
	msStr, seqStr, found := strings.Cut(id, "-")
	if !found {
		return 0, 0, false
	}
	ms, errMs := strconv.ParseInt(msStr, 10, 64)
	seq, errSeq := strconv.ParseInt(seqStr, 10, 64)
	if errMs != nil || errSeq != nil {
		return 0, 0, false
	}
	return ms, seq, true
}

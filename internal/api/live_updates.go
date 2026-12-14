package api

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"

	"github/Ansh-dS/echo/internal/queue"
)

// PushLiveTaskUpdates pushes live progress updates for GET /tasks/{id}/events over Server-Sent Events (SSE).
func (s *Server) PushLiveTaskUpdates(w http.ResponseWriter, r *http.Request) {
	// 1. Validate the target task ID from the URL path
	taskID := extractIDFromPath(r)
	if taskID == "" {
		writeJSONError(w, http.StatusBadRequest, "task id is required")
		return
	}

	// 2. Ensure the response writer supports flushing buffered bytes immediately
	flusher, canFlush := w.(http.Flusher)
	if !canFlush {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported by server")
		return
	}

	// 3. Set SSE headers to keep the connection open and prevent proxy/browser buffering
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	// Send initial connection event/message
	initialEvent := queue.TaskUpdateToBrowser{
		Type:      "connected",
		TaskID:    taskID,
		Data:      "SSE connection established",
		Timestamp: time.Now().UTC(),
	}
	pushEventToBrowser(w, flusher, initialEvent)

	// 4. Subscribe to this task's Redis Pub/Sub channel and close it when the client disconnects
	clientCtx := r.Context()
	redisSubscription := s.queue.CreateListenerToTask(clientCtx, taskID)
	if redisSubscription != nil {
		defer redisSubscription.Close()
	}

	// Replay any events missed before reconnect using Last-Event-ID
	lastEventID := r.Header.Get("Last-Event-ID")
	if lastEventID == "" {
		lastEventID = r.URL.Query().Get("last_event_id")
	}
	if lastEventID != "" {
		if missedEvents, err := s.queue.GetUpdatesAfterLastUpdateID(clientCtx, taskID, lastEventID); err == nil {
			for _, missed := range missedEvents {
				pushEventToBrowser(w, flusher, missed)
			}
		}
	}

	// 5. Parse incoming Redis JSON messages in the background into a Go channel
	parsedEvents := readTaskUpdatesFromRedis(clientCtx, redisSubscription)

	// 6. Start a 15-second heartbeat ticker so idle connections aren't dropped
	keepAliveTicker := time.NewTicker(15 * time.Second)
	defer keepAliveTicker.Stop()

	for {
		select {
		case <-clientCtx.Done():
			slog.Debug("client closed SSE stream", "task_id", taskID)
			return

		case taskUpdate, channelOpen := <-parsedEvents:
			if !channelOpen {
				return
			}
			if taskUpdate != nil {
				pushEventToBrowser(w, flusher, *taskUpdate)
				if taskUpdate.Type == "done" {
					return
				}
			}
		
		// keeping the connection b/w browser and server alive by sending ": heartbeat" message
		case <-keepAliveTicker.C:
			// Ping heartbeat comment to keep connection open
			_, _ = fmt.Fprintf(w, ": heartbeat\n\n")
			flusher.Flush()
		}
	}
}

// readTaskUpdatesFromRedis reads raw JSON messages from Redis Pub/Sub and forwards parsed events.
func readTaskUpdatesFromRedis(ctx context.Context, subscription *redis.PubSub) <-chan *queue.TaskUpdateToBrowser {
	parsedEvents := make(chan *queue.TaskUpdateToBrowser, 32)
	if subscription == nil {
		return parsedEvents
	}

	redisMessages := subscription.Channel()
	go func() {
		defer close(parsedEvents)
		for {
			select {
			case <-ctx.Done():
				return
			case redisMsg, channelOpen := <-redisMessages:
				if !channelOpen {
					return
				}
				var parsed queue.TaskUpdateToBrowser
				if err := json.Unmarshal([]byte(redisMsg.Payload), &parsed); err == nil {
					select {
					case parsedEvents <- &parsed:
					case <-ctx.Done():
						return
					}
				}
			}
		}
	}()

	return parsedEvents
}

// pushEventToBrowser serializes and flushes an event to the HTTP response writer.
func pushEventToBrowser(w http.ResponseWriter, flusher http.Flusher, event queue.TaskUpdateToBrowser) {
	data, err := json.Marshal(event)
	if err != nil {
		return
	}

	if event.LastUpdateID != "" {
		_, _ = fmt.Fprintf(w, "id: %s\n", event.LastUpdateID)
	}
	_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.Type, data)
	flusher.Flush()
}

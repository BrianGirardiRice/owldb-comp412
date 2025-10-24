package database

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// sseEvent represents a single SSE (Server-Sent Event) message.
// Each event has a type, associated data payload, and a unique ID.
type sseEvent struct {
	eventType string // The type of event (e.g., "update", "delete")
	data      string // Payload of the event
	id        string // Unique event ID for client-side tracking/reconnection
}

// subscriptionInfo tracks a subscriber and the specific resource instance they subscribed to.
// This ensures that if a resource is deleted and recreated with the same path,
// the old subscription won't receive events for the new instance.
type subscriptionInfo struct {
	ch       chan sseEvent // Channel for sending events to this subscriber
	instance interface{}   // Pointer to the specific *Document or *Collection instance
}

// intervalSubscriptionInfo tracks a subscriber to a collection interval.
// Only documents within the [start, end] range trigger events.
type intervalSubscriptionInfo struct {
	ch       chan sseEvent
	instance interface{} // Pointer to the specific *Collection instance
	start    string      // Start of interval range (inclusive)
	end      string      // End of interval range (inclusive)
}

// subscriptionHandler manages all SSE subscriptions for documents and collections.
type subscriptionHandler struct {
	docSubscribers        map[string][]subscriptionInfo         // Maps document path to list of subscribers
	collectionSubscribers map[string][]subscriptionInfo         // Maps collection path to list of subscribers
	intervalSubscribers   map[string][]intervalSubscriptionInfo // Maps collection path to list of interval subscribers
	subscribersMtx        sync.Mutex                            // Protects both subscriber maps from concurrency issues
	eventCounter          atomic.Uint64                         // Monotonically increasing counter for unique event IDs
}

// newSubscriptionHandler creates a new subscription manager.
func newSubscriptionHandler() *subscriptionHandler {
	return &subscriptionHandler{
		docSubscribers:        make(map[string][]subscriptionInfo),
		collectionSubscribers: make(map[string][]subscriptionInfo),
		intervalSubscribers:   make(map[string][]intervalSubscriptionInfo),
	}
}

// nextEventID generates and returns a new unique event ID for SSE messages.
// Event IDs are monotonically increasing integers.
func (sh *subscriptionHandler) nextEventID() string {
	id := sh.eventCounter.Add(1)
	return fmt.Sprintf("%d", id)
}

// addSubscriber adds a subscriber channel to the specified subscription map (document or collection).
// The instance parameter is a pointer to the specific resource being subscribed to,
// ensuring events are only sent for this particular instance.
func (sh *subscriptionHandler) addSubscriber(subMap map[string][]subscriptionInfo, path string, ch chan sseEvent, instance interface{}) {
	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()

	// Append the subscriber info to the list for the given path.
	subMap[path] = append(subMap[path], subscriptionInfo{ch: ch, instance: instance})
	slog.Info("Subscriber added", "path", path, "total", len(subMap[path]))
}

// addIntervalSubscriber adds an interval-based subscriber to a collection.
func (sh *subscriptionHandler) addIntervalSubscriber(path string, ch chan sseEvent, instance *Collection, start, end string) {
	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()
	sh.intervalSubscribers[path] = append(sh.intervalSubscribers[path], intervalSubscriptionInfo{
		ch:       ch,
		instance: instance,
		start:    start,
		end:      end,
	})
	slog.Info("Interval subscriber added", "path", path, "interval", fmt.Sprintf("[%s,%s]", start, end), "total", len(sh.intervalSubscribers[path]))
}

// removeSubscriber removes a subscriber channel from the specified subscription map.
// If the last subscriber is removed for a path, the map entry is deleted entirely.
func (sh *subscriptionHandler) removeSubscriber(subMap map[string][]subscriptionInfo, path string, ch chan sseEvent) {
	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()

	subs := subMap[path]
	for i, sub := range subs {
		if sub.ch == ch {
			// Remove the matching channel from the slice.
			subMap[path] = append(subs[:i], subs[i+1:]...)
			if len(subMap[path]) == 0 {
				// Delete the map entry if no subscribers remain.
				delete(subMap, path)
				slog.Info("Subscriber removed, map entry deleted", "path", path)
			} else {
				slog.Info("Subscriber removed", "path", path, "remaining", len(subMap[path]))
			}
			break
		}
	}
}

// removeIntervalSubscriber removes an interval subscriber.
func (sh *subscriptionHandler) removeIntervalSubscriber(path string, ch chan sseEvent) {
	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()
	subs := sh.intervalSubscribers[path]
	for i, sub := range subs {
		if sub.ch == ch {
			sh.intervalSubscribers[path] = append(subs[:i], subs[i+1:]...)
			if len(sh.intervalSubscribers[path]) == 0 {
				delete(sh.intervalSubscribers, path)
				slog.Info("Interval subscriber removed, map entry deleted", "path", path)
			} else {
				slog.Info("Interval subscriber removed", "path", path, "remaining", len(sh.intervalSubscribers[path]))
			}
			break
		}
	}
}

// isInInterval checks if a document name falls within the [start, end] interval.
// Empty start means no lower bound, empty end means no upper bound.
func isInInterval(docName string, start string, end string) bool {
	if start != "" && docName < start {
		return false
	}
	if end != "" && docName > end {
		return false
	}
	return true
}

// subscribeHandler establishes an SSE connection with a client.
//
// It sends the initial resource state (document or collection) as an update event,
// followed by any subsequent update or delete events until the client disconnects.
// The connection persists even after receiving a delete event, but no events from
// recreated resources with the same name will be sent (different instance).
//
// For collections, if the collection is empty, no initial update event is sent.
// The connection simply waits for document creation/modification/deletion events.
func (sh *subscriptionHandler) subscribeHandler(w http.ResponseWriter, r *http.Request, resource interface{}, subscriptionPath string, isDocument bool, isCollection bool, doc *Document, coll *Collection) {
	slog.Info("SSE subscription request received", "path", subscriptionPath)

	// Ensure that the ResponseWriter supports flushing (required for SSE).
	flusher, ok := w.(http.Flusher)
	if !ok {
		slog.Error("ResponseWriter does not support flushing")
		w.WriteHeader(http.StatusInternalServerError)
		_, err := w.Write([]byte("\"Streaming unsupported\""))
		if err != nil {
			slog.Error("Failed to write error response", "error", err)
		}
		return
	}

	// Set SSE-specific headers.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if !isDocument && !isCollection {
		slog.Error("Invalid resource type for subscription", "path", subscriptionPath, "type", fmt.Sprintf("%T", resource))
		w.WriteHeader(http.StatusBadRequest)
		_, err := w.Write([]byte("\"Invalid resource type\""))
		if err != nil {
			slog.Error("Failed to write error response", "error", err)
		}
		return
	}

	resourceType := "collection"
	if isDocument {
		resourceType = "document"
	}
	slog.Info("Subscription type determined", "path", subscriptionPath, "type", resourceType)

	// Send initial state before starting subscription - only for if non-empty resource.
	//
	// An example is that we shouldn't send state if a collection has no documents in it.
	var shouldSendInitial bool
	var initialData string
	isIntervalSubscription := false
	intervalStart := ""
	intervalEnd := ""

	if isDocument {
		// For documents, always send the current state.
		docJSON, err := doc.MarshalJSON()
		if err != nil {
			slog.Error("Failed to marshal initial document", "path", subscriptionPath, "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Failed to marshal document\""))
			if err != nil {
				slog.Error("Failed to write error response", "error", err)
			}
			return
		}
		initialData = string(docJSON)
		shouldSendInitial = true
	} else if isCollection {
		// Extract interval parameters from query string for collection subscriptions
		interval := r.URL.Query().Get("interval")
		if interval != "" {
			isIntervalSubscription = true
			resourceType = "interval"
			interval = strings.TrimPrefix(interval, "[")
			interval = strings.TrimSuffix(interval, "]")
			intervalParts := strings.Split(interval, ",")
			if len(intervalParts) == 2 {
				intervalStart = intervalParts[0]
				intervalEnd = intervalParts[1]
			}
		}

		// For collections, only send initial state if there are documents.
		allDocsJson := make([]json.RawMessage, 0)
		docs, err := coll.queryCollection(intervalStart, intervalEnd)
		if err != nil {
			slog.Error("Failed to list initial collection", "path", subscriptionPath, "error", err)
			w.WriteHeader(http.StatusInternalServerError)
			_, err := w.Write([]byte("\"Failed to list collection\""))
			if err != nil {
				slog.Error("Failed to write error response", "error", err)
			}
			return
		}

		// Only send initial update if collection has documents.
		if len(docs) > 0 {
			for _, d := range docs {
				marshalled, err := d.MarshalJSON()
				if err != nil {
					slog.Error("Failed to marshal document in collection", "path", subscriptionPath, "error", err)
					continue
				}
				allDocsJson = append(allDocsJson, marshalled)
			}
			encoded, err := json.Marshal(allDocsJson)
			if err != nil {
				slog.Error("Failed to marshal collection", "path", subscriptionPath, "error", err)
				w.WriteHeader(http.StatusInternalServerError)
				_, err := w.Write([]byte("\"Failed to marshal collection\""))
				if err != nil {
					slog.Error("Failed to write error response", "error", err)
				}
				return
			}
			initialData = string(encoded)
			shouldSendInitial = true
		} else {
			shouldSendInitial = false
			slog.Info("Collection is empty, not sending initial update", "path", subscriptionPath)
		}
	}

	// Send initial state as an "update" event only if there's content.
	if shouldSendInitial {
		fmt.Fprintf(w, "event: update\ndata: %s\nid: %s\n\n", initialData, sh.nextEventID())
		flusher.Flush()
		slog.Info("Sent initial state as update event", "path", subscriptionPath, "type", resourceType)
	}

	// Create a channel for incoming events specific to this subscription.
	eventCh := make(chan sseEvent, 10)

	// Register the subscriber with the specific instance pointer.
	// This ties the subscription to this exact resource instance.
	if isDocument {
		sh.addSubscriber(sh.docSubscribers, subscriptionPath, eventCh, doc)
	} else if isIntervalSubscription {
		sh.addIntervalSubscriber(subscriptionPath, eventCh, coll, intervalStart, intervalEnd)
	} else {
		sh.addSubscriber(sh.collectionSubscribers, subscriptionPath, eventCh, coll)
	}

	// Ensure cleanup and removal of the subscriber when the connection closes.
	defer func() {
		if isDocument {
			sh.removeSubscriber(sh.docSubscribers, subscriptionPath, eventCh)
		} else if isIntervalSubscription {
			sh.removeIntervalSubscriber(subscriptionPath, eventCh)
		} else {
			sh.removeSubscriber(sh.collectionSubscribers, subscriptionPath, eventCh)
		}
		close(eventCh)
		slog.Info("SSE subscription closed", "path", subscriptionPath, "type", resourceType)
	}()

	// Send comment every 15 seconds to keep the connection alive.
	comment := time.NewTicker(15 * time.Second)
	defer comment.Stop()

	// Listen for events or disconnection.
	for {
		select {
		case ev, ok := <-eventCh:
			if !ok {
				slog.Debug("Event channel closed", "path", subscriptionPath)
				return
			}
			// Send event data to client.
			slog.Debug("Sending SSE event", "path", subscriptionPath, "type", ev.eventType, "id", ev.id)
			fmt.Fprintf(w, "event: %s\ndata: %s\nid: %s\n\n", ev.eventType, ev.data, ev.id)
			flusher.Flush()

			// The client can choose to close if they want, but the subscription stays alive.

		case <-comment.C:
			// Periodic comment line to prevent timeout.
			slog.Debug("Sending comment", "path", subscriptionPath)
			if _, err := fmt.Fprintf(w, ": This is a comment\n\n"); err != nil {
				slog.Warn("Failed to send comment", "path", subscriptionPath, "error", err)
				return
			}
			flusher.Flush()

		case <-r.Context().Done():
			// Client disconnected or connection closed.
			slog.Info("Client disconnected (context done)", "path", subscriptionPath)
			return
		}
	}
}

// broadcastUpdate sends an "update" event to all subscribers of a document
// and its parent collection.
//
// Only subscribers to the specific document instance will receive the event.
// Collection subscribers only receive updates if they're subscribed to the specific
// collection instance that contains this document.
func (sh *subscriptionHandler) broadcastUpdate(docPath string, doc *Document, parentCollection *Collection) {
	if doc == nil {
		slog.Error("broadcastUpdate called with nil document", "path", docPath)
		return
	}

	slog.Info("Broadcasting update event", "docPath", docPath)

	// Marshal the document.
	docJSON, err := doc.MarshalJSON()
	if err != nil {
		slog.Error("broadcastUpdate: failed to marshal document", "path", docPath, "error", err)
		return
	}

	// Create the event struct for broadcasting.
	ev := sseEvent{
		eventType: "update",
		data:      string(docJSON),
		id:        sh.nextEventID(),
	}

	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()

	// Send to document subscribers.
	docSubCount := len(sh.docSubscribers[docPath])
	for _, sub := range sh.docSubscribers[docPath] {
		select {
		case sub.ch <- ev:
			// Successfully sent
		default:
			slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
		}
	}
	slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)

	// Send to collection subscribers, which is the parent collection.
	// Only send to subscribers of the specific collection instance that contains this document.
	collectionPath := getParentPath(docPath)
	if collectionPath != "" && parentCollection != nil {
		sentCount := 0
		for _, sub := range sh.collectionSubscribers[collectionPath] {
			if sub.instance != parentCollection {
				slog.Debug("Skipping collection subscriber - different instance",
					"subscribed_instance", fmt.Sprintf("%p", sub.instance),
					"current_instance", fmt.Sprintf("%p", parentCollection))
				continue
			}

			select {
			case sub.ch <- ev:
				sentCount++
			default:
				slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
			}
		}
		slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath,
			"totalSubs", len(sh.collectionSubscribers[collectionPath]), "sent", sentCount)

		// Send to interval subscribers if document name is in their range
		docName := getDocumentName(docPath)
		intervalSubCount := len(sh.intervalSubscribers[collectionPath])
		intervalSent := 0

		slog.Debug("Checking interval subscribers", "collectionPath", collectionPath,
			"docName", docName, "totalIntervalSubs", intervalSubCount)

		for _, sub := range sh.intervalSubscribers[collectionPath] {
			slog.Debug("Checking interval sub", "docName", docName,
				"interval", fmt.Sprintf("[%s,%s]", sub.start, sub.end),
				"instanceMatch", sub.instance == parentCollection)

			if sub.instance != parentCollection {
				continue
			}
			if isInInterval(docName, sub.start, sub.end) {
				select {
				case sub.ch <- ev:
					intervalSent++
					slog.Debug("Sent to interval subscriber", "docName", docName, "interval", fmt.Sprintf("[%s,%s]", sub.start, sub.end))
				default:
					slog.Warn("Interval subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
				}
			} else {
				slog.Debug("Document not in interval", "docName", docName, "interval", fmt.Sprintf("[%s,%s]", sub.start, sub.end))
			}
		}

		slog.Debug("Sent to interval subscribers", "collectionPath", collectionPath,
			"totalIntervalSubs", intervalSubCount, "sent", intervalSent)
	}

	slog.Info("broadcastUpdate completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// broadcastDelete sends a "delete" event for a single document.
//
// Notifies both document-level and collection-level subscribers that a document has been removed.
// This should be called BEFORE actually deleting the document to ensure subscribers receive the event.
// Delete events are sent to all document subscribers at the path (not instance-filtered).
// Collection subscribers only receive the event if subscribed to the specific collection instance.
func (sh *subscriptionHandler) broadcastDelete(docPath string, parentCollection *Collection) {
	slog.Info("Broadcasting delete event", "docPath", docPath)

	// Marshal the document path as the event data.
	dataBytes, err := json.Marshal(docPath)
	if err != nil {
		slog.Error("broadcastDelete: failed to marshal path", "path", docPath, "error", err)
		return
	}

	ev := sseEvent{
		eventType: "delete",
		data:      string(dataBytes),
		id:        sh.nextEventID(),
	}

	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()

	// Send to document subscribers
	docSubCount := len(sh.docSubscribers[docPath])
	for _, sub := range sh.docSubscribers[docPath] {
		select {
		case sub.ch <- ev:
			// Successfully sent
		default:
			slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
		}
	}
	slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)

	// Send to the parent collection's subscribers.
	// Only send to subscribers of the specific collection instance.
	collectionPath := getParentPath(docPath)
	if collectionPath != "" && parentCollection != nil {
		sentCount := 0
		for _, sub := range sh.collectionSubscribers[collectionPath] {
			if sub.instance != parentCollection {
				slog.Debug("Skipping collection subscriber - different instance",
					"subscribed_instance", fmt.Sprintf("%p", sub.instance),
					"current_instance", fmt.Sprintf("%p", parentCollection))
				continue
			}

			select {
			case sub.ch <- ev:
				sentCount++
			default:
				slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
			}
		}
		slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath,
			"totalSubs", len(sh.collectionSubscribers[collectionPath]), "sent", sentCount)

		// Send to interval subscribers if document name is in their range
		docName := getDocumentName(docPath)
		for _, sub := range sh.intervalSubscribers[collectionPath] {
			if sub.instance != parentCollection {
				continue
			}
			if isInInterval(docName, sub.start, sub.end) {
				select {
				case sub.ch <- ev:
					slog.Debug("Sent delete to interval subscriber", "docName", docName, "interval", fmt.Sprintf("[%s,%s]", sub.start, sub.end))
				default:
					slog.Warn("Interval subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
				}
			}
		}
	}

	slog.Info("broadcastDelete completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// broadcastCollectionDelete sends a "delete" event when a collection is removed.
//
// This notifies all clients subscribed to that specific collection instance.
// This should be called before actually deleting the collection to ensure subscribers receive the event.
// Delete events are instance-filtered - only subscribers to this exact collection instance receive it.
func (sh *subscriptionHandler) broadcastCollectionDelete(collectionPath string, coll *Collection) {
	if coll == nil {
		slog.Error("broadcastCollectionDelete called with nil collection", "path", collectionPath)
		return
	}

	slog.Info("Broadcasting collection delete event", "collectionPath", collectionPath)

	// Marshal the collection path.
	dataBytes, err := json.Marshal(collectionPath)
	if err != nil {
		slog.Error("broadcastCollectionDelete: failed to marshal path", "path", collectionPath, "error", err)
		return
	}

	ev := sseEvent{
		eventType: "delete",
		data:      string(dataBytes),
		id:        sh.nextEventID(),
	}

	sh.subscribersMtx.Lock()
	defer sh.subscribersMtx.Unlock()

	// Send to collection subscribers (only those subscribed to this specific instance).
	subCount := len(sh.collectionSubscribers[collectionPath])
	for _, sub := range sh.collectionSubscribers[collectionPath] {
		// Only send if this is the same instance they subscribed to
		if sub.instance != coll {
			slog.Debug("Skipping subscriber - different collection instance",
				"subscribed_instance", fmt.Sprintf("%p", sub.instance),
				"current_instance", fmt.Sprintf("%p", coll))
			continue
		}

		select {
		case sub.ch <- ev:
			// Successfully sent
		default:
			slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
		}
	}
	slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", subCount)

	// Send to interval subscribers
	for _, sub := range sh.intervalSubscribers[collectionPath] {
		if sub.instance != coll {
			continue
		}
		select {
		case sub.ch <- ev:
		default:
			slog.Warn("Interval subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
		}
	}
	slog.Info("broadcastCollectionDelete completed", "collectionPath", collectionPath, "eventID", ev.id)
}

// NOT NECESSARY ANYMORE
// // sendToSubscribers sends an SSE event to subscribers in the provided list.
// // Only sends to subscribers whose instance matches.
// //
// // If a subscriber's channel is full, the event is dropped and a warning is logged.
// func (sh *subscriptionHandler) sendToSubscribers(subs []subscriptionInfo, ev sseEvent, instance interface{}) {
// 	for _, sub := range subs {
// 		// Only send if this is the same instance they subscribed to.
// 		if sub.instance != instance {
// 			slog.Debug("Skipping subscriber - different instance",
// 				"subscribed_instance", fmt.Sprintf("%p", sub.instance),
// 				"current_instance", fmt.Sprintf("%p", instance))
// 			continue
// 		}

// 		select {
// 		case sub.ch <- ev:
// 			// Queus event to subscriber.
// 		default:
// 			// Drop the event if the channel buffer is full.
// 			slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
// 		}
// 	}
// }

// getParentPath extracts and returns the parent collection path from a given document path.
//
// An example is "/users/123" should return "/users".
// Returns an empty string if the path is root or invalid.
func getParentPath(path string) string {
	if path == "" || path == "/" {
		return ""
	}

	// Trim trailing slash, if present.
	path = strings.TrimRight(path, "/")

	// Find the last slash to identify the parent path.
	idx := strings.LastIndex(path, "/")

	if idx <= 0 {
		return ""
	}

	return path[:idx]
}

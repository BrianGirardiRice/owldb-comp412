// Package database implements Server-Sent Events (SSE) for OwlDB.
//
// It provides mechanisms to manage real-time subscriptions for documents and collections,
// allowing clients to receive live updates and deletions through persistent HTTP connections.
// Subscriptions are tied to specific resource instances, so recreated resources with the
// same name will not trigger events for existing subscriptions.
package database

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// sseEvent represents a single SSE (Server-Sent Event) message.
// Each event has a type, associated data payload, and a unique ID.
type sseEvent struct {
	eventType string
	data      string
	id        string
}

// subscriptionInfo tracks a subscriber and the specific resource instance they subscribed to.
// This ensures that if a resource is deleted and recreated with the same path,
// the old subscription won't receive events for the new instance.
type subscriptionInfo struct {
	ch       chan sseEvent // Channel for sending events to this subscriber
	instance interface{}   // Pointer to the specific *Document or *Collection instance
}

// docSubscribers maps document paths to a list of subscribed channels.
// Each subscription tracks both the event channel and the specific document instance.
var docSubscribers = make(map[string][]subscriptionInfo)

// collectionSubscribers maps collection paths to their subscribed channels.
// Each subscription tracks both the event channel and the specific collection instance.
var collectionSubscribers = make(map[string][]subscriptionInfo)

// subscribersMtx protects concurrent access to both subscriber maps.
var subscribersMtx sync.Mutex

// eventCounter tracks the total number of SSE events sent.
// Used to generate unique event IDs for SSE messages.
var eventCounter uint64

// counterMtx protects concurrent access to eventCounter.
var counterMtx sync.Mutex

// nextEventID generates and returns a new unique event ID for SSE messages.
// Event IDs are monotonically increasing integers.
func nextEventID() string {
	counterMtx.Lock()
	defer counterMtx.Unlock()
	eventCounter++
	return fmt.Sprintf("%d", eventCounter)
}

// addSubscriber adds a subscriber channel to the specified subscription map (document or collection).
// The instance parameter is a pointer to the specific resource being subscribed to,
// ensuring events are only sent for this particular instance.
func addSubscriber(subMap map[string][]subscriptionInfo, path string, ch chan sseEvent, instance interface{}) {
	subscribersMtx.Lock()
	defer subscribersMtx.Unlock()

	// Append the subscriber info to the list for the given path.
	subMap[path] = append(subMap[path], subscriptionInfo{ch: ch, instance: instance})
	slog.Info("Subscriber added", "path", path, "total", len(subMap[path]))
}

// removeSubscriber removes a subscriber channel from the specified subscription map.
// If the last subscriber is removed for a path, the map entry is deleted entirely.
func removeSubscriber(subMap map[string][]subscriptionInfo, path string, ch chan sseEvent) {
	subscribersMtx.Lock()
	defer subscribersMtx.Unlock()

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

// SubscribeHandler establishes an SSE connection with a client.
//
// It sends the initial resource state (document or collection) as an "update" event,
// followed by any subsequent update or delete events until the client disconnects.
// The connection persists even after receiving a delete event, but no events from
// recreated resources with the same name will be sent (different instance).
//
// For collections, if the collection is empty, no initial update event is sent.
// The connection simply waits for document creation/modification/deletion events.
func SubscribeHandler(w http.ResponseWriter, r *http.Request, resource interface{}, subscriptionPath string) {
	slog.Info("SSE subscription request received", "path", subscriptionPath)

	// Ensure that the ResponseWriter supports flushing (required for SSE).
	flusher, ok := w.(http.Flusher)
	if !ok {
		slog.Error("ResponseWriter does not support flushing")
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	// Set SSE-specific headers.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	// Determine whether the resource is a Document or Collection.
	// We capture the actual pointers to track the specific instance.
	doc, isDocument := resource.(*Document)
	coll, isCollection := resource.(*Collection)

	if !isDocument && !isCollection {
		slog.Error("Invalid resource type for subscription", "path", subscriptionPath, "type", fmt.Sprintf("%T", resource))
		http.Error(w, "Invalid resource type", http.StatusBadRequest)
		return
	}

	resourceType := "collection"
	if isDocument {
		resourceType = "document"
	}
	slog.Info("Subscription type determined", "path", subscriptionPath, "type", resourceType)

	// Send initial state before starting subscription (only for non-empty resources).
	var shouldSendInitial bool
	var initialData string

	if isDocument {
		// For documents, always send the current state.
		docJSON, err := doc.MarshalJSON()
		if err != nil {
			slog.Error("Failed to marshal initial document", "path", subscriptionPath, "error", err)
			http.Error(w, "Failed to marshal document", http.StatusInternalServerError)
			return
		}
		initialData = string(docJSON)
		shouldSendInitial = true // Always send initial state for documents
	} else if isCollection {
		// For collections, only send initial state if there are documents.
		allDocsJson := make([]json.RawMessage, 0)
		docs, err := coll.ListAllInCollection()
		if err != nil {
			slog.Error("Failed to list initial collection", "path", subscriptionPath, "error", err)
			http.Error(w, "Failed to list collection", http.StatusInternalServerError)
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
				http.Error(w, "Failed to marshal collection", http.StatusInternalServerError)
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
		fmt.Fprintf(w, "event: update\ndata: %s\nid: %s\n\n", initialData, nextEventID())
		flusher.Flush()
		slog.Info("Sent initial state as update event", "path", subscriptionPath, "type", resourceType)
	}

	// Create a channel for incoming events specific to this subscription.
	eventCh := make(chan sseEvent, 10)

	// Register the subscriber with the specific instance pointer.
	// This ties the subscription to this exact resource instance.
	if isDocument {
		addSubscriber(docSubscribers, subscriptionPath, eventCh, doc)
	} else {
		addSubscriber(collectionSubscribers, subscriptionPath, eventCh, coll)
	}

	// Ensure cleanup and removal of the subscriber when the connection closes.
	defer func() {
		if isDocument {
			removeSubscriber(docSubscribers, subscriptionPath, eventCh)
		} else {
			removeSubscriber(collectionSubscribers, subscriptionPath, eventCh)
		}
		close(eventCh)
		slog.Info("SSE subscription closed", "path", subscriptionPath, "type", resourceType)
	}()

	// Send heartbeat comments every 15 seconds to keep the connection alive.
	comment := time.NewTicker(15 * time.Second)
	defer comment.Stop()

	// Main loop: listen for events or disconnection.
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

			// Do NOT close connection on delete - let it persist.
			// The client can choose to close if they want, but the subscription stays alive.

		case <-comment.C:
			// Periodic comment line to prevent idle timeout.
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

// BroadcastUpdate sends an "update" event to all subscribers of a document
// and its parent collection. This keeps both document-level and
// collection-level subscribers in sync.
//
// Only subscribers to the specific document instance will receive the event.
// Collection subscribers only receive updates if they're subscribed to the specific
// collection instance that contains this document.
func BroadcastUpdate(docPath string, doc *Document, parentCollection *Collection) {
	if doc == nil {
		slog.Error("BroadcastUpdate called with nil document", "path", docPath)
		return
	}

	slog.Info("Broadcasting update event", "docPath", docPath)

	// Marshal the document to get its full JSON representation.
	docJSON, err := doc.MarshalJSON()
	if err != nil {
		slog.Error("BroadcastUpdate: failed to marshal document", "path", docPath, "error", err)
		return
	}

	// Create the event struct for broadcasting.
	ev := sseEvent{
		eventType: "update",
		data:      string(docJSON),
		id:        nextEventID(),
	}

	subscribersMtx.Lock()

	// Send to document subscribers (only those subscribed to this specific instance).
	docSubCount := len(docSubscribers[docPath])
	sendToSubscribers(docSubscribers[docPath], ev, doc)
	slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)

	// Send to collection subscribers (parent collection).
	// Only send to subscribers of the specific collection instance that contains this document.
	collectionPath := getParentPath(docPath)
	if collectionPath != "" && parentCollection != nil {
		collSubCount := len(collectionSubscribers[collectionPath])
		for _, sub := range collectionSubscribers[collectionPath] {
			// Only send if subscribed to this specific collection instance
			if sub.instance != parentCollection {
				slog.Debug("Skipping collection subscriber - different instance",
					"subscribed_instance", fmt.Sprintf("%p", sub.instance),
					"current_instance", fmt.Sprintf("%p", parentCollection))
				continue
			}

			select {
			case sub.ch <- ev:
				// Successfully sent
			default:
				slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
			}
		}
		slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", collSubCount)
	}

	subscribersMtx.Unlock()

	slog.Info("BroadcastUpdate completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// BroadcastDelete sends a "delete" event for a single document.
//
// Notifies both document-level and collection-level subscribers that a document has been removed.
// This should be called BEFORE actually deleting the document to ensure subscribers receive the event.
// Delete events are sent to all document subscribers at the path (not instance-filtered).
// Collection subscribers only receive the event if subscribed to the specific collection instance.
func BroadcastDelete(docPath string, parentCollection *Collection) {
	slog.Info("Broadcasting delete event", "docPath", docPath)

	// Marshal the document path as the event data.
	dataBytes, err := json.Marshal(docPath)
	if err != nil {
		slog.Error("BroadcastDelete: failed to marshal path", "path", docPath, "error", err)
		return
	}

	ev := sseEvent{
		eventType: "delete",
		data:      string(dataBytes),
		id:        nextEventID(),
	}

	subscribersMtx.Lock()

	// Send to document subscribers (all subscribers at this path).
	docSubCount := len(docSubscribers[docPath])
	for _, sub := range docSubscribers[docPath] {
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
		collSubCount := len(collectionSubscribers[collectionPath])
		for _, sub := range collectionSubscribers[collectionPath] {
			// Only send if subscribed to this specific collection instance
			if sub.instance != parentCollection {
				slog.Debug("Skipping collection subscriber - different instance",
					"subscribed_instance", fmt.Sprintf("%p", sub.instance),
					"current_instance", fmt.Sprintf("%p", parentCollection))
				continue
			}

			select {
			case sub.ch <- ev:
				// Successfully sent
			default:
				slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
			}
		}
		slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", collSubCount)
	}

	subscribersMtx.Unlock()

	slog.Info("BroadcastDelete completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// BroadcastCollectionDelete sends a "delete" event when a collection is removed.
//
// This notifies all clients subscribed to that specific collection instance.
// This should be called BEFORE actually deleting the collection to ensure subscribers receive the event.
// Delete events are instance-filtered - only subscribers to this exact collection instance receive it.
func BroadcastCollectionDelete(collectionPath string, coll *Collection) {
	if coll == nil {
		slog.Error("BroadcastCollectionDelete called with nil collection", "path", collectionPath)
		return
	}

	slog.Info("Broadcasting collection delete event", "collectionPath", collectionPath)

	// Marshal the collection path for transmission.
	dataBytes, err := json.Marshal(collectionPath)
	if err != nil {
		slog.Error("BroadcastCollectionDelete: failed to marshal path", "path", collectionPath, "error", err)
		return
	}

	ev := sseEvent{
		eventType: "delete",
		data:      string(dataBytes),
		id:        nextEventID(),
	}

	subscribersMtx.Lock()

	// Send to collection subscribers (only those subscribed to this specific instance).
	subCount := len(collectionSubscribers[collectionPath])
	for _, sub := range collectionSubscribers[collectionPath] {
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

	subscribersMtx.Unlock()

	slog.Info("BroadcastCollectionDelete completed", "collectionPath", collectionPath, "eventID", ev.id)
}

// sendToSubscribers safely sends an SSE event to subscribers in the provided list.
// Only sends to subscribers whose instance matches (for instance tracking).
//
// If a subscriber's channel is full, the event is dropped and a warning is logged.
func sendToSubscribers(subs []subscriptionInfo, ev sseEvent, instance interface{}) {
	for _, sub := range subs {
		// Only send if this is the same instance they subscribed to.
		if sub.instance != instance {
			slog.Debug("Skipping subscriber - different instance",
				"subscribed_instance", fmt.Sprintf("%p", sub.instance),
				"current_instance", fmt.Sprintf("%p", instance))
			continue
		}

		select {
		case sub.ch <- ev:
			// Successfully queued event to subscriber.
		default:
			// Drop the event if the channel buffer is full.
			slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
		}
	}
}

// getParentPath extracts and returns the parent collection path from a given document path.
//
// For example, "/users/123" → "/users".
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
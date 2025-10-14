// Package database implements Server-Sent Events (SSE) for OwlDB.
//
// It provides mechanisms to manage real-time subscriptions for documents and collections,
// allowing clients to receive live updates and deletions through persistent HTTP connections.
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

var (
    // docSubscribers maps document paths to a list of subscribed channels.
    docSubscribers = make(map[string][]chan sseEvent)

    // collectionSubscribers maps collection paths to their subscribed channels.
    collectionSubscribers = make(map[string][]chan sseEvent)

    // subscribersMtx protects access to both subscriber maps.
    subscribersMtx sync.Mutex

    // eventCounter tracks the total number of SSE events sent.
    eventCounter uint64

    // counterMtx protects concurrent access to eventCounter.
    counterMtx sync.Mutex
)

// nextEventID generates and returns a new unique event ID for SSE messages.
func nextEventID() string {
    counterMtx.Lock()
    defer counterMtx.Unlock()
    eventCounter++
    return fmt.Sprintf("%d", eventCounter)
}

// addSubscriber adds a subscriber channel to the specified subscription map (document or collection).
func addSubscriber(subMap map[string][]chan sseEvent, path string, ch chan sseEvent) {
    subscribersMtx.Lock()
    defer subscribersMtx.Unlock()

    // Append the subscriber channel to the list for the given path.
    subMap[path] = append(subMap[path], ch)
    slog.Info("Subscriber added", "path", path, "total", len(subMap[path]))
}

// removeSubscriber removes a subscriber channel from the specified subscription map.
// If the last subscriber is removed for a path, the map entry is deleted entirely.
func removeSubscriber(subMap map[string][]chan sseEvent, path string, ch chan sseEvent) {
    subscribersMtx.Lock()
    defer subscribersMtx.Unlock()

    subs := subMap[path]
    for i, sub := range subs {
        if sub == ch {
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
// It sends the initial resource state (document or collection) followed by
// any subsequent update or delete events until the client disconnects.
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

    // Send the initial snapshot of the resource to the client.
    var initialData string
    if isDocument {
        // Marshal a single document to JSON.
        docJSON, err := doc.MarshalJSON()
        if err != nil {
            slog.Error("Failed to marshal initial document", "path", subscriptionPath, "error", err)
            http.Error(w, "Failed to marshal document", http.StatusInternalServerError)
            return
        }
        initialData = string(docJSON)
    } else if isCollection {
        // Marshal all documents in the collection into a JSON array.
        allDocsJson := make([]json.RawMessage, 0)
        docs, err := coll.ListAllInCollection()
        if err != nil {
            slog.Error("Failed to list initial collection", "path", subscriptionPath, "error", err)
            http.Error(w, "Failed to list collection", http.StatusInternalServerError)
            return
        }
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
    }

    // Send the initial update event to the client.
    fmt.Fprintf(w, "event: update\ndata: %s\nid: %s\n\n", initialData, nextEventID())
    flusher.Flush()
    slog.Info("Sent update state", "path", subscriptionPath, "type", resourceType)

    // Create a channel for incoming events specific to this subscription.
    eventCh := make(chan sseEvent, 10)

    // Register the subscriber for either a document or a collection.
    if isDocument {
        addSubscriber(docSubscribers, subscriptionPath, eventCh)
    } else {
        addSubscriber(collectionSubscribers, subscriptionPath, eventCh)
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
func BroadcastUpdate(docPath string, doc *Document) {
    if doc == nil {
        slog.Error("BroadcastUpdate called with nil document", "path", docPath)
        return
    }

    slog.Info("Broadcasting update event", "docPath", docPath)

    // Marshal the document into JSON format.
    docJSON, err := doc.MarshalJSON()
    if err != nil {
        slog.Error("BroadcastUpdate: failed to marshal document", "path", docPath, "error", err)
        return
    }

    // Construct the payload containing path, document, and metadata.
    updatePayload := map[string]interface{}{
        "path": docPath,
        "doc":  json.RawMessage(docJSON),
        "meta": map[string]interface{}{
            "timestamp": time.Now().Unix(),
        },
    }

    payloadBytes, err := json.Marshal(updatePayload)
    if err != nil {
        slog.Error("BroadcastUpdate: failed to marshal update payload", "path", docPath, "error", err)
        return
    }

    // Create the event struct for broadcasting.
    ev := sseEvent{
        eventType: "update",
        data:      string(payloadBytes),
        id:        nextEventID(),
    }

    subscribersMtx.Lock()

    // Send event to all subscribers of the document.
    docSubCount := len(docSubscribers[docPath])
    sendToSubscribers(docSubscribers[docPath], ev)
    slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)

    // Send event to subscribers of the parent collection.
    collectionPath := getParentPath(docPath)
    if collectionPath != "" {
        collSubCount := len(collectionSubscribers[collectionPath])
        sendToSubscribers(collectionSubscribers[collectionPath], ev)
        slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", collSubCount)
    }

    subscribersMtx.Unlock()

    slog.Info("BroadcastUpdate completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// BroadcastDelete sends a "delete" event for a single document.
//
// Notifies both document-level and collection-level subscribers that a document has been removed.
func BroadcastDelete(docPath string) {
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

    // Send event to document subscribers.
    docSubCount := len(docSubscribers[docPath])
    sendToSubscribers(docSubscribers[docPath], ev)
    slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)

    // Send event to the parent collection’s subscribers.
    collectionPath := getParentPath(docPath)
    if collectionPath != "" {
        collSubCount := len(collectionSubscribers[collectionPath])
        sendToSubscribers(collectionSubscribers[collectionPath], ev)
        slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", collSubCount)
    }

    subscribersMtx.Unlock()

    slog.Info("BroadcastDelete completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// BroadcastCollectionDelete sends a "delete" event when a collection is removed.
//
// This notifies all clients subscribed to that collection.
func BroadcastCollectionDelete(collectionPath string) {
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

    // Send event to all collection subscribers.
    subCount := len(collectionSubscribers[collectionPath])
    sendToSubscribers(collectionSubscribers[collectionPath], ev)
    slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", subCount)

    subscribersMtx.Unlock()

    slog.Info("BroadcastCollectionDelete completed", "collectionPath", collectionPath, "eventID", ev.id)
}

// sendToSubscribers safely sends an SSE event to all subscribers in the provided list.
//
// If a subscriber’s channel is full, the event is dropped and a warning is logged.
func sendToSubscribers(subs []chan sseEvent, ev sseEvent) {
    for _, ch := range subs {
        select {
        case ch <- ev:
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

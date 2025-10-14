package database

import (
    "encoding/json"
    "fmt"
    "net/http"
    "strings"
    "sync"
    "time"
    "log/slog"
)

type sseEvent struct {
    eventType string
    data      string
    id        string
}

var (
    docSubscribers        = make(map[string][]chan sseEvent)
    collectionSubscribers = make(map[string][]chan sseEvent)
    subscribersMtx        sync.Mutex

    eventCounter uint64
    counterMtx   sync.Mutex
)

func nextEventID() string {
    counterMtx.Lock()
    defer counterMtx.Unlock()
    eventCounter++
    return fmt.Sprintf("%d", eventCounter)
}

// addSubscriber adds a subscriber channel to the specified subscription map
func addSubscriber(subMap map[string][]chan sseEvent, path string, ch chan sseEvent) {
    subscribersMtx.Lock()
    defer subscribersMtx.Unlock()
    subMap[path] = append(subMap[path], ch)
    slog.Info("Subscriber added", "path", path, "total", len(subMap[path]))
}

// removeSubscriber removes a subscriber channel from the specified subscription map
func removeSubscriber(subMap map[string][]chan sseEvent, path string, ch chan sseEvent) {
    subscribersMtx.Lock()
    defer subscribersMtx.Unlock()
    subs := subMap[path]
    for i, sub := range subs {
        if sub == ch {
            subMap[path] = append(subs[:i], subs[i+1:]...)
            if len(subMap[path]) == 0 {
                delete(subMap, path)
                slog.Info("Subscriber removed, map entry deleted", "path", path)
            } else {
                slog.Info("Subscriber removed", "path", path, "remaining", len(subMap[path]))
            }
            break
        }
    }
}

// SubscribeHandler handles client subscriptions over SSE.
// Sends initial state, then all events until disconnect.
func SubscribeHandler(w http.ResponseWriter, r *http.Request, resource interface{}, subscriptionPath string) {
    slog.Info("SSE subscription request received", "path", subscriptionPath)
    
    flusher, ok := w.(http.Flusher)
    if !ok {
        slog.Error("ResponseWriter does not support flushing")
        http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
        return
    }

    w.Header().Set("Content-Type", "text/event-stream")
    w.Header().Set("Cache-Control", "no-cache")
    w.Header().Set("Connection", "keep-alive")
    w.Header().Set("Access-Control-Allow-Origin", "*")

    // Determine resource type and capture actual objects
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

    // Send initial state before starting subscription
    var initialData string
    if isDocument {
        docJSON, err := doc.MarshalJSON()
        if err != nil {
            slog.Error("Failed to marshal initial document", "path", subscriptionPath, "error", err)
            http.Error(w, "Failed to marshal document", http.StatusInternalServerError)
            return
        }
        initialData = string(docJSON)
    } else if isCollection {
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

    // Send initial state
    fmt.Fprintf(w, "event: update\ndata: %s\nid: %s\n\n", initialData, nextEventID())
    flusher.Flush()
    slog.Info("Sent update state", "path", subscriptionPath, "type", resourceType)

    eventCh := make(chan sseEvent, 10)

    // Add to the appropriate subscription list
    if isDocument {
        addSubscriber(docSubscribers, subscriptionPath, eventCh)
    } else {
        addSubscriber(collectionSubscribers, subscriptionPath, eventCh)
    }

    // Cleanup on disconnect
    defer func() {
        if isDocument {
            removeSubscriber(docSubscribers, subscriptionPath, eventCh)
        } else {
            removeSubscriber(collectionSubscribers, subscriptionPath, eventCh)
        }
        close(eventCh)
        slog.Info("SSE subscription closed", "path", subscriptionPath, "type", resourceType)
    }()

    // Send comment line every 15 seconds to keep connection alive
    comment := time.NewTicker(15 * time.Second)
    defer comment.Stop()

    for {
        select {
        case ev, ok := <-eventCh:
            if !ok {
                slog.Debug("Event channel closed", "path", subscriptionPath)
                return
            }
            slog.Debug("Sending SSE event", "path", subscriptionPath, "type", ev.eventType, "id", ev.id)
            fmt.Fprintf(w, "event: %s\ndata: %s\nid: %s\n\n", ev.eventType, ev.data, ev.id)
            flusher.Flush()
            
        case <-comment.C:
            slog.Debug("Sending comment", "path", subscriptionPath)
            if _, err := fmt.Fprintf(w, ": This is a comment\n\n"); err != nil {
                slog.Warn("Failed to send comment", "path", subscriptionPath, "error", err)
                return
            }
            flusher.Flush()
            
        case <-r.Context().Done():
            slog.Info("Client disconnected (context done)", "path", subscriptionPath)
            return
        }
    }
}

// BroadcastUpdate sends an "update" event to all subscribers of a document and its containing collection.
func BroadcastUpdate(docPath string, doc *Document) {
    if doc == nil {
        slog.Error("BroadcastUpdate called with nil document", "path", docPath)
        return
    }

    slog.Info("Broadcasting update event", "docPath", docPath)

    // Marshal the document itself
    docJSON, err := doc.MarshalJSON()
    if err != nil {
        slog.Error("BroadcastUpdate: failed to marshal document", "path", docPath, "error", err)
        return
    }

    // Build JSON payload with "path", "doc", and "meta"
    updatePayload := map[string]interface{}{
        "path": docPath,
        "doc":  json.RawMessage(docJSON),
        "meta": map[string]interface{}{
            "timestamp": time.Now().Unix(), // or other useful metadata
        },
    }

    payloadBytes, err := json.Marshal(updatePayload)
    if err != nil {
        slog.Error("BroadcastUpdate: failed to marshal update payload", "path", docPath, "error", err)
        return
    }

    // Construct the SSE event
    ev := sseEvent{
        eventType: "update",
        data:      string(payloadBytes),
        id:        nextEventID(),
    }

    subscribersMtx.Lock()

    // Send to document subscribers
    docSubCount := len(docSubscribers[docPath])
    sendToSubscribers(docSubscribers[docPath], ev)
    slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)

    // Send to parent collection subscribers
    collectionPath := getParentPath(docPath)
    if collectionPath != "" {
        collSubCount := len(collectionSubscribers[collectionPath])
        sendToSubscribers(collectionSubscribers[collectionPath], ev)
        slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", collSubCount)
    }

    subscribersMtx.Unlock()

    slog.Info("BroadcastUpdate completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}


// BroadcastDelete sends delete event for a document
func BroadcastDelete(docPath string) {
    slog.Info("Broadcasting delete event", "docPath", docPath)
    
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

    // Send to document subscribers
    docSubCount := len(docSubscribers[docPath])
    sendToSubscribers(docSubscribers[docPath], ev)
    slog.Debug("Sent to document subscribers", "docPath", docPath, "count", docSubCount)
    
    // Send to collection subscribers
    collectionPath := getParentPath(docPath)
    if collectionPath != "" {
        collSubCount := len(collectionSubscribers[collectionPath])
        sendToSubscribers(collectionSubscribers[collectionPath], ev)
        slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", collSubCount)
    }
    
    subscribersMtx.Unlock()
    
    slog.Info("BroadcastDelete completed", "docPath", docPath, "collectionPath", collectionPath, "eventID", ev.id)
}

// BroadcastCollectionDelete sends delete event for a collection
func BroadcastCollectionDelete(collectionPath string) {
    slog.Info("Broadcasting collection delete event", "collectionPath", collectionPath)
    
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

    // Send to collection subscribers
    subCount := len(collectionSubscribers[collectionPath])
    sendToSubscribers(collectionSubscribers[collectionPath], ev)
    slog.Debug("Sent to collection subscribers", "collectionPath", collectionPath, "count", subCount)
    
    subscribersMtx.Unlock()
    
    slog.Info("BroadcastCollectionDelete completed", "collectionPath", collectionPath, "eventID", ev.id)
}

// sendToSubscribers sends an event to all subscriber channels in the list
func sendToSubscribers(subs []chan sseEvent, ev sseEvent) {
    for _, ch := range subs {
        select {
        case ch <- ev:
            // Successfully sent
        default:
            // Channel full - subscriber is slow
            slog.Warn("Subscriber channel full, dropping event", "eventType", ev.eventType, "eventID", ev.id)
        }
    }
}

// getParentPath returns the parent collection path for a document
func getParentPath(path string) string {
    if path == "" || path == "/" {
        return ""
    }

    path = strings.TrimRight(path, "/")
    idx := strings.LastIndex(path, "/")

    if idx <= 0 {
        return ""
    }

    return path[:idx]
}
// Package main provides the entry point for the OwlDB server.
//
// This program initializes authentication, loads the provided JSON schema,
// optionally preloads authentication tokens, and starts an HTTP server that
// serves the OwlDB API.
//
// Usage:
//
//	go run . -s <schema-file> [-p <port>] [-t <token-file>]
//
// Flags:
//
//	-p  Port to listen on (default 3318)
//	-s  Path to a JSON Schema file (required)
//	-t  Path to a token file (optional)
//
// Examples:
//
//	go run main.go -s schema.json
//	go run main.go -s schema.json -t tokens.json -p 8080
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/auth"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database/index"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/http_server"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// SimpleMapIndexFactory implements database.IndexFactory using SimpleMapIndex.
// This is the concrete implementation that connects the database package
// to the index package, following the dependency injection pattern.
type SimpleMapIndexFactory struct{}

// NewDocumentIndex creates a new index for document storage.
func (f *SimpleMapIndexFactory) NewDocumentIndex() database.DBIndex[string, *database.Document] {
	return index.NewSimpleMapIndex[string, *database.Document]()
}

// NewCollectionIndex creates a new index for collection storage.
func (f *SimpleMapIndexFactory) NewCollectionIndex() database.DBIndex[string, *database.Collection] {
	return index.NewSimpleMapIndex[string, *database.Collection]()
}

// main sets up the OwlDB HTTP server with authentication and schema validation.
//
// It performs the following steps:
//  1. Parses command-line flags for port, schema file, and optional token file.
//  2. Loads and compiles the provided JSON schema for document validation.
//  3. Initializes authentication and loads any pre-existing tokens with 24-hour expiry.
//  4. Constructs the OwlDB HTTP handler via http_server.New().
//  5. Starts the HTTP server on the given port and listens for shutdown signals.
//
// The server gracefully shuts down when it receives an interrupt (Ctrl-C) or SIGTERM.
func main() {
	var server http.Server
	var port int
	var err error

	// Your code goes here.
	var jsonSchemaFilename string

	store := auth.NewTokenStorage()
	authSvc := auth.NewAuthService(store)

	portFlag := flag.Int("p", 3318, "Port to listen on (default 3318)")
	flag.StringVar(&jsonSchemaFilename, "s", "", "JSON schema file name")
	tokenFlag := flag.String("t", "", "Token file name")

	flag.Parse()

	if jsonSchemaFilename == "" {
		slog.Error("Error: -s <JSON schema file name> is required")
		os.Exit(2)
	}

	//Load and parse token file if not empty
	if *tokenFlag != "" {
		slog.Info("Loading tokens:", "tokens", *tokenFlag)

		data, err := os.ReadFile(*tokenFlag)
		if err != nil {
			slog.Error("Unable to read token file", "file", *tokenFlag, "error", err)
			os.Exit(2)
		}

		var tokens map[string]string
		if err := json.Unmarshal(data, &tokens); err != nil {
			slog.Error("Invalid token JSON", "error", err)
			os.Exit(2)
		}

		//Install tokens with expiry 24 hours from now
		expiry := time.Now().UTC().Add(24 * time.Hour)
		for user, token := range tokens {

			//Empty user or token are not allowed
			if token == "" || user == "" {
				slog.Warn("Skipping empty user or token", "user", user)
				continue
			}
			// Try to save the token
			if err := store.Save(token, user, expiry); err != nil {
				slog.Warn("Could not install token", "user", user, "error", err)
			} else {
				slog.Info("Installed token for user", "user", user)
			}
		}
	}

	slog.Info("Flags", "port", *portFlag, "-s", jsonSchemaFilename, "-t", *tokenFlag)

	// Create a JSON Schema compiler
	compiler := jsonschema.NewCompiler()

	// Compile JSON schema
	sch, err := compiler.Compile(jsonSchemaFilename)
	if err != nil {
		slog.Error("Failed to compile schema", "error", err)
		os.Exit(1)
	}

	// Create the index factory - this is the only place where we import the index package!
	// This factory will be injected into the database layer, enabling decoupling.
	indexFactory := &SimpleMapIndexFactory{}

	// Create our root document which will hold all databases
	root := database.NewRootDocument(indexFactory)

	// Inject all dependencies
	h := http_server.NewHandler(root, sch, authSvc)

	// Create the HTTP handler with injected dependencies
	// Note: You'll need to pass the indexFactory to http_server.New() if it creates
	// database instances, or create the root document here and pass it to the handler
	handler := http_server.New(h)

	port = *portFlag
	server.Addr = fmt.Sprintf("%s%d", "localhost:", port)
	server.Handler = handler

	// DO NOT IGNORE THIS COMMENT!
	// The following code should go last and remain unchanged. Note that you
	// must actually initialize 'server' and 'port' before this.  Also note that
	// the server is started below by calling 'server.ListenAndServe()'.  You
	// must not start the server before this.

	// signal.Notify requires the channel to be buffered
	ctrlc := make(chan os.Signal, 1)
	signal.Notify(ctrlc, os.Interrupt, syscall.SIGTERM)
	go func() {
		// Wait for Ctrl-C signal
		<-ctrlc
		server.Close()
	}()

	// Start server
	slog.Info("Listening", "port", port)
	err = server.ListenAndServe()
	if err != nil && err != http.ErrServerClosed {
		slog.Error("Server closed", "error", err)
	} else {
		slog.Info("Server closed", "error", err)
	}
}

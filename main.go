// This file is a skeleton for your project. You should replace this
// comment with true documentation.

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

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/auth"
	"github.com/RICE-COMP318-FALL25/owldb-p1group34/http_server"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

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

	root := database.NewRootDocument()

    dbhandler := http_server.NewHandler(root, sch, authSvc)
	handler := http_server.New(dbhandler, sch, authSvc)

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

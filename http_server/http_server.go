package http_server

import "net/http"

func New() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("PUT /v1/{database}", idk)
	mux.HandleFunc("GET /v1/{database}", idk)
	mux.HandleFunc("PUT /v1/{database}/documentName", idk)
	mux.HandleFunc("GET /v1/{database}/documentName", idk)
}

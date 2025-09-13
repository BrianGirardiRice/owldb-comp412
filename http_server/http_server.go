package http_server

import (
	"encoding/json"
	"net/http"
	//"sync"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/database"
)

func New() http.Handler {
	collection := database.NewCollection("a")
	doc := database.Document{"a/b", nil, nil, make(map[string]*database.Collection)}
	collection.Children["b"] = &doc
	rootDoc := database.RootDocument{map[string]*database.Collection{"a": &collection}}
	everythingInCollectionA := rootDoc.Children["a"].ListAllInCollection()
	println(everythingInCollectionA)
	marshalled, _ := json.Marshal(everythingInCollectionA)
	println(marshalled)
	myString := string(marshalled[:])
	println(myString)

	//mux := http.NewServeMux()

	//mux.HandleFunc("PUT /v1/{database}", idk)
	//mux.HandleFunc("GET /v1/{database}", idk)
	//mux.HandleFunc("PUT /v1/{database}/documentName", idk)
	//mux.HandleFunc("GET /v1/{database}/documentName", idk)

	// DEBUG
	return nil
}

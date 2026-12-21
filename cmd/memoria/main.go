package main

import (
	"context"
	"log"

	"github.com/ezemati/tp-so-go/internal/memoria"
)

func main() {
	settings, err := memoria.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	server, err := memoria.New(context.Background(), settings)
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(server.ListenAndServe())
}

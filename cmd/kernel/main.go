package main

import (
	"context"
	"log"

	"github.com/ezemati/tp-so-go/internal/kernel"
)

func main() {
	settings, err := kernel.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	server := kernel.New(context.Background(), settings)
	log.Fatal(server.ListenAndServe())
}

package main

import (
	"context"
	"log"

	"github.com/ezemati/tp-so-go/internal/cpu"
)

func main() {
	settings, err := cpu.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	server := cpu.New(context.Background(), settings)
	log.Fatal(server.ListenAndServe())
}

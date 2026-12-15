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
	k := kernel.New(context.Background(), settings)
	log.Fatal(k.ListenAndServe())
}

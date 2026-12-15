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
	processor := cpu.New(context.Background(), settings)
	log.Fatal(processor.ListenAndServe())
}

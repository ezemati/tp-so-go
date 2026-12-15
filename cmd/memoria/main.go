package main

import (
	"fmt"
	"log"

	"github.com/ezemati/tp-so-go/internal/memoria"
)

func main() {
	settings, err := memoria.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	// TODO: Start the Memoria HTTP server and event loop for paging and swap.
	fmt.Printf("Memoria config: %+v\n", settings)
}

package main

import (
	"fmt"
	"log"

	"github.com/ezemati/tp-so-go/internal/kernel"
)

func main() {
	settings, err := kernel.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Kernel config: %+v\n", settings)
}

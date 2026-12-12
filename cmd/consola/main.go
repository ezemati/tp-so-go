package main

import (
	"fmt"
	"log"

	"github.com/ezemati/tp-so-go/internal/consola"
)

func main() {
	settings, err := consola.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Consola config: %+v\n", settings)
}

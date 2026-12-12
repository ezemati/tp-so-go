package main

import (
	"fmt"
	"log"

	"github.com/ezemati/tp-so-go/internal/cpu"
)

func main() {
	settings, err := cpu.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("CPU config: %+v\n", settings)
}

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/ezemati/tp-so-go/internal/consola"
)

func main() {
	settings, err := consola.LoadConfig()
	if err != nil {
		log.Fatal(err)
	}
	start := time.Now()
	if err := consola.Run(context.Background(), settings, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Process exited successfully (elapsed: %s)\n", time.Since(start).Round(time.Millisecond))
}

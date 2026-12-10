package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: smoke-replay <replay|capture|sanitize|gitserve> ...")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "replay":
		err = replayMain(os.Args[2:])
	case "capture":
		err = captureMain(os.Args[2:])
	case "sanitize":
		err = sanitizeMain(os.Args[2:])
	case "gitserve":
		err = gitserveMain(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "smoke-replay: unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

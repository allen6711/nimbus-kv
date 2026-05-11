package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
)

func main() {
	addr := flag.String("addr", "localhost:7070", "server address")
	flag.Parse()

	if flag.NArg() < 2 {
		usage()
		os.Exit(2)
	}
	cmd := flag.Arg(0)
	key := flag.Arg(1)
	url := fmt.Sprintf("http://%s/kv/%s", *addr, key)

	switch cmd {
	case "get":
		resp, err := http.Get(url)
		exitOn(err)
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			fmt.Fprintln(os.Stderr, "(not found)")
			os.Exit(1)
		}
		if resp.StatusCode != 200 {
			fmt.Fprintf(os.Stderr, "error: %s\n", resp.Status)
			os.Exit(1)
		}
		io.Copy(os.Stdout, resp.Body)
		fmt.Println()

	case "put":
		if flag.NArg() < 3 {
			usage()
			os.Exit(2)
		}
		val := flag.Arg(2)
		req, _ := http.NewRequest(http.MethodPut, url, bytes.NewBufferString(val))
		resp, err := http.DefaultClient.Do(req)
		exitOn(err)
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			fmt.Fprintf(os.Stderr, "error: %s\n", resp.Status)
			os.Exit(1)
		}

	case "delete":
		req, _ := http.NewRequest(http.MethodDelete, url, nil)
		resp, err := http.DefaultClient.Do(req)
		exitOn(err)
		defer resp.Body.Close()
		if resp.StatusCode >= 300 {
			fmt.Fprintf(os.Stderr, "error: %s\n", resp.Status)
			os.Exit(1)
		}

	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: nimbus-cli [--addr host:port] <get|put|delete> <key> [value]")
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

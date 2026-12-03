// dataplane sends heartbeats over one TCP connection while the control plane rolls.
package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"time"
)

func main() {
	switch {
	case len(os.Args) == 2 && os.Args[1] == "serve":
		log.Fatal(serve())
	case len(os.Args) == 4 && os.Args[1] == "watch":
		if err := watch(os.Args[2], os.Args[3]); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatal("usage: dataplane serve | dataplane watch address stop-file")
	}
}

func serve() error {
	listener, err := net.Listen("tcp", ":18080")
	if err != nil {
		return err
	}
	defer listener.Close()
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer conn.Close()
			_, _ = io.Copy(conn, conn)
		}()
	}
}

func watch(address, stopFile string) error {
	conn, err := net.DialTimeout("tcp", address, 6*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()

	var echoed [1]byte
	for n := 1; ; n++ {
		if err := conn.SetDeadline(time.Now().Add(2500 * time.Millisecond)); err != nil {
			return err
		}
		if _, err := conn.Write([]byte{byte(n)}); err != nil {
			return fmt.Errorf("heartbeat %d: %w", n, err)
		}
		if _, err := io.ReadFull(conn, echoed[:]); err != nil {
			return fmt.Errorf("heartbeat %d: %w", n, err)
		}
		if echoed[0] != byte(n) {
			return fmt.Errorf("wrong heartbeat payload at %d", n)
		}
		_, _ = fmt.Fprintf(os.Stdout, "sample=%d\n", n)
		if _, err := os.Stat(stopFile); err == nil {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
}

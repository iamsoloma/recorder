package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"time"
)

func main() {
	listener, err := net.Listen("tcp", ":9625")
	if err != nil {
		panic(err)
	}

	defer listener.Close()

	db.StartExpirationCleaner()

	log.Println("Server is listening on port 9625")
	for {
		conn, err := listener.Accept()
		if err != nil {
			continue
		}
		go handleConnection(conn)
	}
}

var db = NewStorage()
var notifier = NewNotifier()

func handleConnection(conn net.Conn) {
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		args := strings.Fields(scanner.Text())
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "SET":
			if len(args) != 3 {
				fmt.Fprintln(conn, "ERROR: wrong arguments\n")
				continue
			}
			db.Set(args[1], args[2])
			fmt.Fprintf(conn, "OK")
		case "GET":
			if len(args) != 2 {
				fmt.Fprintln(conn, "ERROR: wrong arguments\n")
				continue
			}
			key := args[1]
			value, exist := db.Get(key)
			if !exist {
				fmt.Fprintln(conn, "NOT FOUND\n")
				continue
			} else {
				fmt.Fprintln(conn, value)
			}

		case "DEL":
			if len(args) != 2 {
				fmt.Fprintln(conn, "ERROR: wrong arguments\n")
				continue
			}
			key := args[1]
			db.Delete(key)
			fmt.Fprintln(conn, "OK\n")
		case "EXISTS":
			if len(args) != 2 {
				fmt.Fprintln(conn, "ERROR: wrong arguments\n")
				continue
			}
			key := args[1]
			if db.Exists(key) {
				fmt.Fprintln(conn, "TRUE\n")
			} else {
				fmt.Fprintln(conn, "FALSE\n")
			}
		case "KEYS":
			if len(args) != 1 {
				fmt.Fprintln(conn, "ERROR: wrong arguments\n")
				continue
			}
			keys := db.Keys()
			if len(keys) == 0 {
				fmt.Fprintln(conn, "EMPTY\n")
			} else {
				fmt.Fprintln(conn, strings.Join(keys, ", "))
			}

		case "EXPIRE":
			if len(args) != 3 {
				fmt.Fprintln(conn, "ERROR: wrong arguments\n")
				continue
			}
			key := args[1]
			duration, err := time.ParseDuration(args[2])
			if err != nil {
				fmt.Fprintln(conn, "ERROR: invalid duration")
				continue
			}
			db.SetExpire(key, duration)
			fmt.Fprintln(conn, "OK\n")


		case "SUBSCRIBE":
			if len(args) != 2 {
				fmt.Fprintln(conn, "ERROR: wrong arguments")
				continue
			}
			topic := args[1]
			notifier.HandleSubscribe(conn, topic)
			conn.Write([]byte("OK\n"))
		case "PUBLISH":
			if len(args) < 2 {
				fmt.Fprintln(conn, "ERROR: wrong arguments")
				continue
			}
			topic := args[1]
			message := args[2]
			notifier.HandlePublish(topic, message)
			conn.Write([]byte("OK\n"))

		case "EXIT":
			conn.Close()
			return

		default:
			fmt.Fprintln(conn, "ERROR: Unknown command")
		}
	}
}




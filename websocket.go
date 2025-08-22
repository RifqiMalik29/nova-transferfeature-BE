package main

import (
	"log"
	"net/http"
	"strings"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/puzpuzpuz/xsync/v4"
)

const (
	readBufferSize  = 8576    // 8KB read buffer
	writeBufferSize = 1048576 // 1MB write buffer
	pingMessage     = "ping"
	pongResponse    = `{"message":"pong"}`
)

type Client struct {
	Connection *websocket.Conn
	Mutex      sync.Mutex
}

var ConnectedClients = xsync.NewMap[string, *Client]()

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
	EnableCompression: true,
	ReadBufferSize:    readBufferSize,
	WriteBufferSize:   writeBufferSize,
}

func HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("Failed to upgrade connection to WebSocket: %v", err)
		return
	}
	defer conn.Close()

	handleConnection(conn)
}

func sendMessageToAllClients(message []byte) {
	allClients := []*Client{}

	ConnectedClients.Range(func(key string, client *Client) bool {
		allClients = append(allClients, client)
		return true
	})

	for _, client := range allClients {
		go func(c *Client) {
			c.Mutex.Lock()
			defer c.Mutex.Unlock()

			if err := c.Connection.WriteMessage(websocket.TextMessage, message); err != nil {
				log.Printf("Failed to send message to client %s: %v", c.Connection.RemoteAddr(), err)
			}
		}(client)
	}
}

func handleConnection(conn *websocket.Conn) {
	address := conn.RemoteAddr().String()
	log.Printf("New WebSocket connection from: %s", address)

	client := &Client{
		Connection: conn,
		Mutex:      sync.Mutex{},
	}

	ConnectedClients.Store(address, client)
	log.Printf("Client %s added to connected clients", address)

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			log.Printf("Error reading message from client %s: %v", address, err)
			break
		}

		if strings.Contains(string(message), pingMessage) {
			go func() {
				client.Mutex.Lock()
				defer client.Mutex.Unlock()

				if err := client.Connection.WriteMessage(websocket.TextMessage, []byte(pongResponse)); err != nil {
					log.Printf("Failed to send pong to client %s: %v", address, err)
				}
			}()
		}
	}

	ConnectedClients.Delete(address)
	log.Printf("Client %s disconnected and removed from connected clients", address)
}

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gagliardetto/solana-go"
	"github.com/gagliardetto/solana-go/rpc"
	"github.com/gagliardetto/solana-go/rpc/ws"
)

const (
	// WebSocket URL for Helius RPC endpoint
	websocketURL = "wss://mainnet.helius-rpc.com/?api-key=0f803376-0189-4d72-95f6-a5f41cef157d"

	// PumpFun program address on Solana mainnet
	pumpFunProgram = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM"

	// Reconnection delay when connection fails
	reconnectDelay = 2 * time.Second

	// Magic string to identify relevant logs
	logIdentifier = "G3KpTd7r"

	// Program data prefix in log messages
	programDataPrefix = "Program data: "
)

var creationDiscriminator = []byte{27, 114, 169, 77, 222, 235, 99, 118}

type RawEvent struct {
	Name   string           // Token name
	Symbol string           // Token symbol
	Uri    string           // Token metadata URI
	Mint   solana.PublicKey // Token mint address
}

type CreateEvent struct {
	Name   string `json:"name"`
	Symbol string `json:"symbol"`
	Uri    string `json:"uri"`
	Mint   string `json:"mint"`
}

func listenToNewPairs() {
	fmt.Println("Starting to listen for new token pairs...")

	for {
		if err := connectAndListen(); err != nil {
			fmt.Printf("Connection error: %v\n", err)
			fmt.Printf("Reconnecting in %v...\n", reconnectDelay)
			time.Sleep(reconnectDelay)
		}
	}
}

func connectAndListen() error {
	socket, err := ws.Connect(context.Background(), websocketURL)
	if err != nil {
		return fmt.Errorf("failed to connect to WebSocket: %w", err)
	}
	defer socket.Close()

	fmt.Println("Successfully connected to WebSocket")

	sub, err := socket.LogsSubscribeMentions(
		solana.MPK(pumpFunProgram),
		rpc.CommitmentProcessed,
	)
	if err != nil {
		return fmt.Errorf("failed to subscribe to logs: %w", err)
	}

	fmt.Println("Subscribed to PumpFun program logs")

	return listenForMessages(sub)
}

func listenForMessages(sub *ws.LogSubscription) error {
	for {
		message, err := sub.Recv(context.Background())
		if err != nil {
			return fmt.Errorf("error receiving message: %w", err)
		}

		for _, log := range message.Value.Logs {
			if err := processLog(log); err != nil {
				fmt.Printf("Error processing log: %v\n", err)
			}
		}
	}
}

func processLog(log string) error {
	if !strings.Contains(log, logIdentifier) {
		return nil
	}

	data, err := extractProgramData(log)
	if err != nil {
		return fmt.Errorf("failed to extract program data: %w", err)
	}

	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return fmt.Errorf("failed to decode base64 data: %w", err)
	}

	if !bytes.HasPrefix(decoded, creationDiscriminator) {
		return nil
	}

	event, err := DecodeBase64[RawEvent](decoded, creationDiscriminator)
	if err != nil {
		return fmt.Errorf("failed to decode event: %w", err)
	}

	createEvent := CreateEvent{
		Name:   event.Name,
		Symbol: event.Symbol,
		Uri:    event.Uri,
		Mint:   event.Mint.String(),
	}

	marshalled, err := json.Marshal(createEvent)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	fmt.Printf("New token created: %s\n", string(marshalled))

	go sendMessageToAllClients(marshalled)

	return nil
}

func extractProgramData(log string) (string, error) {
	parts := strings.Split(log, programDataPrefix)
	if len(parts) < 2 {
		return "", fmt.Errorf("log does not contain program data")
	}
	return parts[1], nil
}

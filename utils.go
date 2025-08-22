package main

import (
	"bytes"
	"fmt"

	bin "github.com/gagliardetto/binary"
)

func DecodeBorsh(dst interface{}, data []byte) error {
	return bin.NewBorshDecoder(data).Decode(dst)
}

func DecodeBase64[T any](data []byte, discriminator []byte) (*T, error) {
	if len(data) < len(discriminator) {
		return nil, fmt.Errorf("data too short for discriminator: expected %d bytes, got %d",
			len(discriminator), len(data))
	}

	if !bytes.Equal(data[:len(discriminator)], discriminator) {
		return nil, fmt.Errorf("invalid discriminator: expected %v, got %v",
			discriminator, data[:len(discriminator)])
	}

	payload := data[len(discriminator):]

	var event T

	err := DecodeBorsh(&event, payload)
	if err != nil {
		return nil, fmt.Errorf("failed to decode Borsh payload: %w", err)
	}

	return &event, nil
}

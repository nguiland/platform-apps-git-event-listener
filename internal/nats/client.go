package nats

import (
	"fmt"
	"os"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const defaultURL = "nats://nats:4222"

type Client struct {
	conn      *natsgo.Conn
	jetStream jetstream.JetStream
}

func NewClient() (*Client, error) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = defaultURL
	}

	conn, err := natsgo.Connect(
		url,
		natsgo.MaxReconnects(-1),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}

	jetStream, err := jetstream.New(conn)
	if err != nil {
		conn.Close()

		return nil, fmt.Errorf(
			"failed to create JetStream client: %w",
			err,
		)
	}

	return &Client{
		conn:      conn,
		jetStream: jetStream,
	}, nil
}

func (c *Client) Conn() *natsgo.Conn {
	return c.conn
}

func (c *Client) JetStream() jetstream.JetStream {
	return c.jetStream
}

func (c *Client) Close() {
	c.conn.Close()
}

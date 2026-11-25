package mq

import (
	"fmt"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Client wraps an AMQP connection and reconnects lazily if dropped.
type Client struct {
	url  string
	mu   sync.Mutex
	conn *amqp.Connection
}

func New(url string) (*Client, error) {
	c := &Client{url: url}
	_, err := c.dial()
	return c, err
}

func (c *Client) dial() (*amqp.Connection, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil && !c.conn.IsClosed() {
		return c.conn, nil
	}

	conn, err := amqp.Dial(c.url)
	if err != nil {
		return nil, fmt.Errorf("dial rabbitmq: %w", err)
	}
	c.conn = conn
	return conn, nil
}

func (c *Client) Channel() (*amqp.Channel, error) {
	conn, err := c.dial()
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		c.mu.Lock()
		if c.conn == conn {
			_ = c.conn.Close()
			c.conn = nil
		}
		c.mu.Unlock()

		conn, err = c.dial()
		if err != nil {
			return nil, err
		}
		return conn.Channel()
	}
	return ch, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn == nil || c.conn.IsClosed() {
		return nil
	}
	return c.conn.Close()
}

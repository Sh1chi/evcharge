package main

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Ответы приходят в обратном порядке. Один ответ запоздал, другой продублирован.
func TestReadReplies(t *testing.T) {
	first := make(chan []byte, 1)
	second := make(chan []byte, 1)
	pending["1"] = first
	pending["2"] = second
	defer clear(pending)

	replies := make(chan amqp.Delivery, 4)
	replies <- amqp.Delivery{CorrelationId: "2", Body: []byte("second")}
	replies <- amqp.Delivery{CorrelationId: "expired"}
	replies <- amqp.Delivery{CorrelationId: "2", Body: []byte("duplicate")}
	replies <- amqp.Delivery{CorrelationId: "1", Body: []byte("first")}
	close(replies)
	readReplies(replies)

	if len(first) != 1 || string(<-first) != "first" {
		t.Error("неверный ответ на первый запрос")
	}
	if len(second) != 1 || string(<-second) != "second" {
		t.Error("неверный ответ на второй запрос")
	}
	if len(pending) != 0 {
		t.Error("обработанные запросы остались в списке ожидания")
	}
}

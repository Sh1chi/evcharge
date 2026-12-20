// Package messaging описывает маршруты команд в RabbitMQ.
package messaging

import amqp "github.com/rabbitmq/amqp091-go"

const (
	CommandsExchange = "evcharge.commands"
	SessionsQueue    = "sessions.commands"
	StationsQueue    = "stations.commands"
	AssignmentQueue  = "sessions.assign"

	SessionsCreate = "sessions.create"
	SessionsGet    = "sessions.get"
	SessionsFinish = "sessions.finish"
	StationsFind   = "stations.find"
	StationsList   = "stations.list"
	StationsStatus = "stations.status"
)

// DeclareCommands вызывается при запуске каждого сервиса. Даже если первым
// стартует отправитель, у команд уже будут очереди и привязки.
func DeclareCommands(ch *amqp.Channel) error {
	err := ch.ExchangeDeclare(CommandsExchange, "direct", true, false, false, false, nil)
	if err != nil {
		return err
	}

	err = bindQueue(ch, SessionsQueue, SessionsCreate, SessionsGet, SessionsFinish)
	if err != nil {
		return err
	}
	return bindQueue(ch, StationsQueue, StationsFind, StationsList, StationsStatus)
}

func bindQueue(ch *amqp.Channel, queue string, keys ...string) error {
	_, err := ch.QueueDeclare(queue, true, false, false, false, nil)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if err := ch.QueueBind(queue, key, CommandsExchange, false, nil); err != nil {
			return err
		}
	}
	return nil
}

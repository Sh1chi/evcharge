package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/shevcov/evcharge/internal/messaging"
)

// тело запроса POST /api/v1/sessions
type createRequest struct {
	Lat       float64 `json:"lat"`
	Lon       float64 `json:"lon"`
	Connector string  `json:"connector"`
	PowerKW   float64 `json:"power_kw"`
}

// запрос в sessions.get и sessions.finish
type idRequest struct {
	SessionID int64 `json:"session_id"`
}

// запрос в stations.list
type listRequest struct {
	Connector string `json:"connector"`
}

// запрос в stations.status
type statusRequest struct {
	StationID int64  `json:"station_id"`
	Status    string `json:"status"`
}

// из ответа сервиса gateway читает только поле error
type serviceReply struct {
	Error string `json:"error"`
}

var conn *amqp.Connection
var replyQueue string
var nextID atomic.Uint64

// Каждому ожидающему HTTP-запросу соответствует свой канал Go.
var pending = make(map[string]chan []byte)
var pendingMu sync.Mutex

func readReplies(replies <-chan amqp.Delivery) {
	for d := range replies {
		pendingMu.Lock()
		response := pending[d.CorrelationId]
		delete(pending, d.CorrelationId)
		pendingMu.Unlock()

		// После таймаута запрос уже удалён.
		if response != nil {
			response <- d.Body
		}
	}
}

// POST /api/v1/sessions
func createSessionHandler(w http.ResponseWriter, r *http.Request) {
	var req createRequest
	err := json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		http.Error(w, "неверный формат запроса", http.StatusBadRequest)
		return
	}

	body, err := call(r.Context(), messaging.SessionsCreate, req)
	if err != nil {
		log.Println("нет ответа от sessions:", err)
		http.Error(w, "сервис сессий не отвечает", http.StatusGatewayTimeout)
		return
	}
	writeReply(w, body, http.StatusCreated, http.StatusInternalServerError)
}

// GET /api/v1/sessions/{id}
func getSessionHandler(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "неверный номер сессии", http.StatusBadRequest)
		return
	}

	body, err := call(r.Context(), messaging.SessionsGet, idRequest{SessionID: id})
	if err != nil {
		log.Println("нет ответа от sessions:", err)
		http.Error(w, "сервис сессий не отвечает", http.StatusGatewayTimeout)
		return
	}
	writeReply(w, body, http.StatusOK, http.StatusNotFound)
}

// POST /api/v1/sessions/{id}/finish
func finishSessionHandler(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "неверный номер сессии", http.StatusBadRequest)
		return
	}

	body, err := call(r.Context(), messaging.SessionsFinish, idRequest{SessionID: id})
	if err != nil {
		log.Println("нет ответа от sessions:", err)
		http.Error(w, "сервис сессий не отвечает", http.StatusGatewayTimeout)
		return
	}
	writeReply(w, body, http.StatusOK, http.StatusConflict)
}

// GET /api/v1/stations?connector=CCS2
func listStationsHandler(w http.ResponseWriter, r *http.Request) {
	req := listRequest{Connector: r.URL.Query().Get("connector")}

	body, err := call(r.Context(), messaging.StationsList, req)
	if err != nil {
		log.Println("нет ответа от stations:", err)
		http.Error(w, "сервис станций не отвечает", http.StatusGatewayTimeout)
		return
	}
	writeReply(w, body, http.StatusOK, http.StatusInternalServerError)
}

// PATCH /api/v1/stations/{id}, тело {"status": "free"}
func setStatusHandler(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		http.Error(w, "неверный номер станции", http.StatusBadRequest)
		return
	}

	var req statusRequest
	err = json.NewDecoder(r.Body).Decode(&req)
	if err != nil {
		http.Error(w, "неверный формат запроса", http.StatusBadRequest)
		return
	}
	req.StationID = id

	body, err := call(r.Context(), messaging.StationsStatus, req)
	if err != nil {
		log.Println("нет ответа от stations:", err)
		http.Error(w, "сервис станций не отвечает", http.StatusGatewayTimeout)
		return
	}
	writeReply(w, body, http.StatusOK, http.StatusBadRequest)
}

// отдаёт клиенту ответ сервиса, код зависит от поля error
func writeReply(w http.ResponseWriter, body []byte, okCode, errCode int) {
	var reply serviceReply
	json.Unmarshal(body, &reply)

	w.Header().Set("Content-Type", "application/json")
	if reply.Error != "" {
		w.WriteHeader(errCode)
	} else {
		w.WriteHeader(okCode)
	}
	w.Write(body)
}

// Ответ может прийти сразу после публикации, поэтому сначала регистрируем запрос.
func call(ctx context.Context, key string, req any) ([]byte, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	defer ch.Close()

	corrID := strconv.FormatUint(nextID.Add(1), 10)
	response := make(chan []byte, 1)
	pendingMu.Lock()
	pending[corrID] = response
	pendingMu.Unlock()
	defer func() {
		pendingMu.Lock()
		delete(pending, corrID)
		pendingMu.Unlock()
	}()

	body, _ := json.Marshal(req)
	msg := amqp.Publishing{
		ContentType:   "application/json",
		CorrelationId: corrID,
		ReplyTo:       replyQueue,
		Body:          body,
	}

	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	err = ch.PublishWithContext(ctx, messaging.CommandsExchange, key, false, false, msg)
	if err != nil {
		return nil, err
	}
	log.Println("отправлена команда", key, "correlation_id", corrID)

	select {
	case body := <-response:
		return body, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func main() {
	var err error
	conn, err = amqp.Dial(os.Getenv("AMQP_URL"))
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal(err)
	}
	defer ch.Close()
	if err := messaging.DeclareCommands(ch); err != nil {
		log.Fatal(err)
	}

	// Одна временная очередь ответов на весь экземпляр gateway.
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		log.Fatal(err)
	}
	replyQueue = q.Name
	replies, err := ch.Consume(replyQueue, "", true, false, false, false, nil)
	if err != nil {
		log.Fatal(err)
	}
	go readReplies(replies)

	http.HandleFunc("POST /api/v1/sessions", createSessionHandler)
	http.HandleFunc("GET /api/v1/sessions/{id}", getSessionHandler)
	http.HandleFunc("POST /api/v1/sessions/{id}/finish", finishSessionHandler)
	http.HandleFunc("GET /api/v1/stations", listStationsHandler)
	http.HandleFunc("PATCH /api/v1/stations/{id}", setStatusHandler)

	srv := &http.Server{Addr: ":8080"}

	// ListenAndServe не возвращает управление, пока сервер работает
	go func() {
		log.Println("сервер запущен на :8080")
		err := srv.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	// ожидание SIGTERM от docker stop
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("получен сигнал завершения, закрываем сервер")
	srv.Shutdown(context.Background())
	log.Println("сервер остановлен")
}

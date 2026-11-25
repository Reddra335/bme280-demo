package main

import (
	"embed"
	"encoding/json"
	"io/fs"
	"log"
	"math"
	"math/rand"
	"os"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/gofiber/contrib/v3/websocket"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/logger"
	"github.com/gofiber/fiber/v3/middleware/recover"
	"github.com/gofiber/fiber/v3/middleware/static"
)

//go:embed public/*
var embeddedFiles embed.FS

// SensorReading sesuai kontrak JSON frontend index.html
type SensorReading struct {
	ID           int       `json:"id"`
	DeviceID     string    `json:"device_id"`
	Temperatur   float64   `json:"temperatur"`
	Kelembapan   float64   `json:"kelembapan"`
	TekananUdara float64   `json:"tekananUdara"`
	DataDibuat   time.Time `json:"dataDibuat"`
}

// MemoryStore menyimpan data di RAM dengan Ring Buffer (maksimal 100 data)
type MemoryStore struct {
	mu           sync.RWMutex
	readings     []SensorReading
	maxSize      int
	nextID       int
	lastMQTTTime time.Time
}

func NewMemoryStore(maxSize int) *MemoryStore {
	return &MemoryStore{
		readings: make([]SensorReading, 0, maxSize),
		maxSize:  maxSize,
		nextID:   1,
	}
}

func (s *MemoryStore) Add(r SensorReading, fromMQTT bool) SensorReading {
	s.mu.Lock()
	defer s.mu.Unlock()

	r.ID = s.nextID
	s.nextID++
	if r.DeviceID == "" {
		r.DeviceID = "esp32-bme280-01"
	}
	if r.DataDibuat.IsZero() {
		r.DataDibuat = time.Now()
	}
	if fromMQTT {
		s.lastMQTTTime = time.Now()
	}

	if len(s.readings) >= s.maxSize {
		s.readings = append([]SensorReading{r}, s.readings[:s.maxSize-1]...)
	} else {
		s.readings = append([]SensorReading{r}, s.readings...)
	}

	return r
}

func (s *MemoryStore) Latest() (SensorReading, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.readings) == 0 {
		return SensorReading{}, false
	}
	return s.readings[0], true
}

func (s *MemoryStore) All() []SensorReading {
	s.mu.RLock()
	defer s.mu.RUnlock()

	cp := make([]SensorReading, len(s.readings))
	copy(cp, s.readings)
	return cp
}

func (s *MemoryStore) IsMQTTActive() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return !s.lastMQTTTime.IsZero() && time.Since(s.lastMQTTTime) < 6*time.Second
}

// WSHub mengelola koneksi WebSocket multi-user di Fiber v3
type WSHub struct {
	mu      sync.Mutex
	clients map[*websocket.Conn]bool
}

func NewWSHub() *WSHub {
	return &WSHub{
		clients: make(map[*websocket.Conn]bool),
	}
}

func (h *WSHub) Register(conn *websocket.Conn) {
	h.mu.Lock()
	h.clients[conn] = true
	h.mu.Unlock()
}

func (h *WSHub) Unregister(conn *websocket.Conn) {
	h.mu.Lock()
	if _, ok := h.clients[conn]; ok {
		delete(h.clients, conn)
		_ = conn.Close()
	}
	h.mu.Unlock()
}

func (h *WSHub) Broadcast(reading SensorReading) {
	payload, err := json.Marshal(reading)
	if err != nil {
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()

	for conn := range h.clients {
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if err := conn.WriteMessage(websocket.TextMessage, payload); err != nil {
			_ = conn.Close()
			delete(h.clients, conn)
		}
	}
}

func (h *WSHub) ClientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func main() {
	startTime := time.Now()
	store := NewMemoryStore(100)
	hub := NewWSHub()

	// 1. Opsional: Koneksi ke MQTT Broker jika env MQTT_BROKER diisi
	mqttBroker := os.Getenv("MQTT_BROKER")
	if mqttBroker != "" {
		opts := mqtt.NewClientOptions().
			AddBroker(mqttBroker).
			SetClientID("fiber-v3-sre-sub").
			SetAutoReconnect(true)

		if user := os.Getenv("MQTT_USER"); user != "" {
			opts.SetUsername(user)
			opts.SetPassword(os.Getenv("MQTT_PASS"))
		}

		opts.OnConnect = func(c mqtt.Client) {
			log.Printf("[MQTT] Terhubung ke %s", mqttBroker)
			c.Subscribe("bme280/data", 0, func(_ mqtt.Client, msg mqtt.Message) {
				var incoming SensorReading
				if err := json.Unmarshal(msg.Payload(), &incoming); err != nil {
					log.Printf("[MQTT] Payload tidak valid: %v", err)
					return
				}
				saved := store.Add(incoming, true)
				hub.Broadcast(saved)
			})
		}

		mqttClient := mqtt.NewClient(opts)
		if token := mqttClient.Connect(); token.Wait() && token.Error() != nil {
			log.Printf("[MQTT] Gagal terhubung (%v), beralih ke simulator internal.", token.Error())
		}
	} else {
		log.Println("[INFO] MQTT_BROKER tidak diset, menjalankan mode simulator telemetri.")
	}

	// 2. Goroutine Auto-Fallback Simulator
	go func() {
		temp, hum, press := 26.40, 64.50, 938.20
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()

		for range ticker.C {
			if store.IsMQTTActive() {
				continue
			}

			temp = nextStep(temp, 0.25, 23.5, 30.5)
			hum = nextStep(hum, 0.75, 52.0, 82.0)
			press = nextStep(press, 0.30, 933.0, 944.0)

			reading := store.Add(SensorReading{
				DeviceID:     "bme280",
				Temperatur:   math.Round(temp*100) / 100,
				Kelembapan:   math.Round(hum*100) / 100,
				TekananUdara: math.Round(press*100) / 100,
				DataDibuat:   time.Now(),
			}, false)

			hub.Broadcast(reading)
		}
	}()

	// 3. Inisialisasi Fiber v3
	app := fiber.New(fiber.Config{
		AppName: "BME280 SRE Telemetry v1.0",
	})

	app.Use(recover.New())
	app.Use(logger.New())

	// Endpoint SRE Health Check
	app.Get("/healthz", func(c fiber.Ctx) error {
		return c.JSON(fiber.Map{
			"status":         "ok",
			"framework":      "fiber/v3",
			"uptime_seconds": int(time.Since(startTime).Seconds()),
			"ws_clients":     hub.ClientCount(),
			"mqtt_live":      store.IsMQTTActive(),
			"buffer_items":   len(store.All()),
		})
	})

	// API REST BME280
	api := app.Group("/api/bme280")

	api.Get("/terbaru", func(c fiber.Ctx) error {
		latest, ok := store.Latest()
		if !ok {
			return c.JSON(fiber.Map{"data": nil})
		}
		return c.JSON(fiber.Map{"data": latest})
	})

	api.Get("/riwayat", func(c fiber.Ctx) error {
		return c.JSON(fiber.Map{"data": store.All()})
	})

	// Middleware Upgrade & Endpoint WebSocket Fiber v3
	app.Use("/ws", func(c fiber.Ctx) error {
		if websocket.IsWebSocketUpgrade(c) {
			return c.Next()
		}
		return fiber.ErrUpgradeRequired
	})

	app.Get("/ws/bme280", websocket.New(func(c *websocket.Conn) {
		hub.Register(c)
		defer hub.Unregister(c)

		// Kirim data terbaru saat klien pertama kali terhubung
		if latest, ok := store.Latest(); ok {
			if payload, err := json.Marshal(latest); err == nil {
				_ = c.WriteMessage(websocket.TextMessage, payload)
			}
		}

		for {
			if _, _, err := c.ReadMessage(); err != nil {
				break
			}
		}
	}))

	// Sajikan frontend dari embed.FS memakai middleware static Fiber v3
	publicFS, err := fs.Sub(embeddedFiles, "public")
	if err != nil {
		log.Fatal(err)
	}

	app.Use("/", static.New("", static.Config{
		FS:     publicFS,
		Browse: false,
	}))

	port := os.Getenv("PORT")
	if port == "" {
		port = "3000"
	}

	log.Fatal(app.Listen(":" + port))
}

func nextStep(current, maxDelta, minVal, maxVal float64) float64 {
	delta := (rand.Float64()*2 - 1) * maxDelta
	val := current + delta
	if val < minVal {
		return minVal + math.Abs(delta)
	}
	if val > maxVal {
		return maxVal - math.Abs(delta)
	}
	return val
}

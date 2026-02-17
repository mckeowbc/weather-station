package main

import (
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/kelseyhightower/envconfig"
	weathermetrics "github.com/mckeowbc/weather-metrics"
)

type Metric struct {
	Value string
	Type  string
}

func weatherPubHandler(app *App) mqtt.MessageHandler {
	return func(client mqtt.Client, msg mqtt.Message) {
		log.Printf("Received weather message: %s from topic: %s\n", msg.Payload(), msg.Topic())

		var windRainMeasurement weathermetrics.WindRainMeasurement

		if err := json.Unmarshal(msg.Payload(), &windRainMeasurement); err != nil {
			log.Printf("Could not decode json data: %s", err)
			return
		}

		if windRainMeasurement.MessageType == weathermetrics.WIND_RAIN_MESSAGE {
			app.SetWindRainConditions(windRainMeasurement)
			return
		}

		var tempHumidityMeasurement weathermetrics.TempHumidityMeasurement
		if err := json.Unmarshal(msg.Payload(), &tempHumidityMeasurement); err != nil {
			log.Printf("Could not decode json data: %s", err)
			return
		}

		if tempHumidityMeasurement.MessageType == weathermetrics.TEMP_HUMIDITY_MESSAGE {
			app.SetTempHumidityConditions(tempHumidityMeasurement)
			return
		}

		log.Printf("Unrecognized message type")
	}
}

/*
 * Middleware
 */

func logger(next func(http.ResponseWriter, *http.Request)) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		log.Printf("%s %s %s", r.RequestURI, r.RemoteAddr, r.UserAgent())
		next(w, r)
	}
}

type App struct {
	M                 *sync.Mutex
	currentConditions map[string]Metric
	LastUpdate        time.Time
	TZ                *time.Location
}

func NewApp(tz string) *App {
	var mutex sync.Mutex

	l, err := time.LoadLocation(tz)

	if err != nil {
		panic(err)
	}

	app := App{
		M:                 &mutex,
		currentConditions: make(map[string]Metric),
		TZ:                l,
		LastUpdate:        time.Unix(0, 0),
	}

	return &app
}

func (app *App) SetTempHumidityConditions(measurement weathermetrics.TempHumidityMeasurement) {
	app.M.Lock()
	defer app.M.Unlock()
	timestamp, err := weathermetrics.ParseMessageTime(measurement.Timestamp, app.TZ)

	if err != nil {
		log.Println("ERROR: Could not parse date: %s", err)
		return
	}

	app.LastUpdate = *timestamp

	app.currentConditions["timestamp"] = Metric{Value: fmt.Sprintf("%d", timestamp.Unix()), Type: "gauge"}
	app.currentConditions["temperature"] = Metric{Value: fmt.Sprintf("%0.2f", measurement.Temp), Type: "gauge"}
	app.currentConditions["humidity"] = Metric{Value: fmt.Sprintf("%0.2f", measurement.Humidity), Type: "gauge"}
	app.currentConditions["battery"] = Metric{Value: fmt.Sprintf("%d", measurement.Battery), Type: "gauge"}
}

func (app *App) SetWindRainConditions(measurement weathermetrics.WindRainMeasurement) {
	app.M.Lock()
	defer app.M.Unlock()
	timestamp, err := weathermetrics.ParseMessageTime(measurement.Timestamp, app.TZ)

	if err != nil {
		log.Println("ERROR: Could not parse date: %s", err)
		return
	}

	app.LastUpdate = *timestamp

	app.currentConditions["timestamp"] = Metric{Value: fmt.Sprintf("%d", timestamp.Unix()), Type: "gauge"}
	app.currentConditions["battery"] = Metric{Value: fmt.Sprintf("%d", measurement.Battery), Type: "gauge"}
	app.currentConditions["wind_direction"] = Metric{Value: fmt.Sprintf("%0.2f", measurement.WindDirection), Type: "gauge"}
	app.currentConditions["wind_speed"] = Metric{Value: fmt.Sprintf("%0.2f", measurement.WindSpeed), Type: "gauge"}
	app.currentConditions["rain_in"] = Metric{Value: fmt.Sprintf("%0.2f", measurement.RainInches), Type: "gauge"}
}

func (app *App) GetCurrentConditions() map[string]Metric {
	app.M.Lock()
	m := make(map[string]Metric)

	for key, value := range app.currentConditions {
		m[key] = value
	}
	app.M.Unlock()

	return m
}

func (app *App) MetricsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	currentConditions := app.GetCurrentConditions()

	delay := time.Since(app.LastUpdate)

	if delay.Minutes() < 2 {
		for _, key := range slices.Sorted(maps.Keys(currentConditions)) {
			value := currentConditions[key]
			fmt.Fprintf(w, "# TYPE %s %s\n%s %s\n", key, value.Type, key, value.Value)
		}
	}
}

func main() {
	var conf weathermetrics.MQTTConfig
	if err := envconfig.Process("weather", &conf); err != nil {
		log.Fatal(err)
	}

	if len(conf.Username) > 0 && len(conf.Password) == 0 ||
		len(conf.Username) == 0 && len(conf.Password) > 0 {
		log.Fatal("Error: Must specify both username and password")
	}

	app := NewApp("America/New_York")

	log.Printf("Connecting to %s", fmt.Sprintf("tcp://%s", conf.MQTTServer))
	client, _ := weathermetrics.NewMQTTClient(conf, conf.Topic, weatherPubHandler(app))

	if token := client.Connect(); token.Wait() && token.Error() != nil {
		panic(token.Error())
	}
	defer client.Disconnect(250)

	http.HandleFunc("/metrics", logger(app.MetricsHandler))

	log.Print("HTTP Listening on :8080")
	err := http.ListenAndServe(":8080", nil)
	log.Fatal(err)

	// Wait for interrupt signal to gracefully shutdown the subscriber
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	// Unsubscribe and disconnect
	fmt.Println("Unsubscribing and disconnecting...")

	client.Unsubscribe(conf.Topic)
}

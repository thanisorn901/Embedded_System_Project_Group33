#include <WiFi.h>
#include <PubSubClient.h>

const char* WIFI_SSID = "";
const char* WIFI_PASS = "";

const char* MQTT_HOST   = "mqtt.netpie.io";
const int   MQTT_PORT   = 1883;
const char* CLIENT_ID   = "";
const char* MQTT_USER   = "";
const char* MQTT_PASS   = "";

#define QUEUE_SIZE 300

struct Reading {
  uint32_t seq;
  uint32_t ts;
  float value;
};

QueueHandle_t q;
WiFiClient espClient;
PubSubClient mqtt(espClient);
volatile uint32_t dropped = 0;
volatile uint32_t ackSeq = 0;

void onMsg(char*, byte* p, unsigned int n) {
  char b[160];
  if (n > sizeof(b) - 1) n = sizeof(b) - 1;
  memcpy(b, p, n);
  b[n] = 0;
  char* s = strstr(b, "\"seq\":");
  if (s) ackSeq = strtoul(s + 6, NULL, 10);
}

void sensorTask(void*) {
  uint32_t seq = 0;
  TickType_t last = xTaskGetTickCount();
  for (;;) {
    Reading r;
    r.seq = ++seq;
    r.ts = millis();
    r.value = 25.0 + random(-50, 50) / 10.0;

    if (xQueueSend(q, &r, 0) != pdTRUE) {
      Reading old;
      xQueueReceive(q, &old, 0);
      xQueueSend(q, &r, 0);
      dropped++;
    }
    Serial.printf("READ seq=%u backlog=%u dropped=%u\n",
      r.seq, (unsigned)uxQueueMessagesWaiting(q), (unsigned)dropped);
    vTaskDelayUntil(&last, pdMS_TO_TICKS(3000));
  }
}

void senderTask(void*) {
  for (;;) {
    if (WiFi.status() != WL_CONNECTED) {
      WiFi.reconnect();
      vTaskDelay(pdMS_TO_TICKS(5000));
      continue;
    }
    if (!mqtt.connected()) {
      if (!mqtt.connect(CLIENT_ID, MQTT_USER, MQTT_PASS)) {
        Serial.printf("MQTT fail rc=%d\n", mqtt.state());
        vTaskDelay(pdMS_TO_TICKS(2000));
        continue;
      }
      Serial.println("MQTT OK");
      mqtt.subscribe("@msg/e4/data");
    }
    mqtt.loop();

    Reading r;
    if (xQueuePeek(q, &r, pdMS_TO_TICKS(200)) != pdTRUE) continue;

    char msg[140];
    snprintf(msg, sizeof(msg),
      "{\"data\":{\"node\":\"node1\",\"seq\":%u,\"ts\":%lu,\"value\":%.1f}}",
      r.seq, r.ts, r.value);

    ackSeq = 0;
    if (mqtt.publish("@msg/e4/data", msg)) {
      uint32_t t0 = millis();
      while (ackSeq != r.seq && millis() - t0 < 3000 && mqtt.loop())
        vTaskDelay(pdMS_TO_TICKS(10));
    }

    if (ackSeq == r.seq) {
      mqtt.publish("@shadow/data/update", msg);
      Reading head;
      if (xQueuePeek(q, &head, 0) == pdTRUE && head.seq == r.seq)
        xQueueReceive(q, &head, 0);
      Serial.printf("ACK seq=%u backlog=%u\n",
        r.seq, (unsigned)uxQueueMessagesWaiting(q));
      vTaskDelay(pdMS_TO_TICKS(1500));
    } else {
      Serial.printf("NO ACK seq=%u (kept)\n", r.seq);
      vTaskDelay(pdMS_TO_TICKS(500));
    }
  }
}

void setup() {
  Serial.begin(115200);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setCallback(onMsg);

  q = xQueueCreate(QUEUE_SIZE, sizeof(Reading));
  xTaskCreate(sensorTask, "sensor", 4096, NULL, 2, NULL);
  xTaskCreate(senderTask, "sender", 8192, NULL, 1, NULL);
}

void loop() { vTaskDelay(portMAX_DELAY); }
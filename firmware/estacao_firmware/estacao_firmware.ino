// Estacao meteorologica IoT - firmware (Fase 1)
// ESP32 DevKit V1 + BMP180 (I2C) + DHT11
//
// MQTT_ENABLED 0 -> modo simulado: Wi-Fi + NTP + payload impresso no Serial (sem AWS)
// MQTT_ENABLED 1 -> publica no AWS IoT Core via MQTT/TLS (precisa de PubSubClient e certificados)
//
// Bibliotecas: Adafruit BMP085 Library, DHT sensor library (+ dependencias)
//              PubSubClient (Nick O'Leary) - somente com MQTT_ENABLED 1
// Serial Monitor: 115200 baud

#define MQTT_ENABLED 0

#include <Wire.h>
#include <WiFi.h>
#include <Preferences.h>
#include <time.h>
#include <Adafruit_BMP085.h>
#include <DHT.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include "secrets.h"

#if MQTT_ENABLED
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#endif

// ---------- Pinos e sensores ----------
#define SDA_PIN 21
#define SCL_PIN 22
#define DHT_PIN 4
#define DHT_TYPE DHT11
#define OLED_SDA_PIN 25  // OLED num segundo barramento I2C (Wire1), separado do BMP180
#define OLED_SCL_PIN 26
#define OLED_ADDR 0x3C   // SSD1306 128x64 I2C
#define OLED_W 128
#define OLED_H 64

// ---------- Parametros ----------
const uint32_t PUBLISH_INTERVAL_MS = 10000;   // 5-10 s conforme o contrato
const uint32_t WIFI_TIMEOUT_MS = 20000;
const uint32_t NTP_TIMEOUT_MS = 15000;
const time_t   NTP_VALID_AFTER = 1700000000;  // epoch minimo para considerar o relogio valido
const uint32_t SEQ_SAVE_EVERY = 50;           // grava seq na flash a cada N mensagens

Adafruit_BMP085 bmp;
DHT dht(DHT_PIN, DHT_TYPE);
Preferences prefs;
Adafruit_SSD1306 oled(OLED_W, OLED_H, &Wire1, -1, 100000, 100000);  // I2C a 100 kHz (mais tolerante a fios longos)

bool bmpOk = false;
bool oledOk = false;
uint32_t seq = 0;
uint32_t lastPublish = 0;
char topic[96];

#if MQTT_ENABLED
WiFiClientSecure net;
PubSubClient mqtt(net);
#endif

// ---------- Utilidades ----------
void printIso(time_t t) {
  struct tm tmv;
  gmtime_r(&t, &tmv);
  char buf[24];
  strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tmv);
  Serial.print(buf);
}

// ---------- Display OLED ----------
// wifi: Wi-Fi conectado | mqttState: 0 = offline, 1 = online, 2 = simulado (MQTT desligado)
void drawDisplay(float temp, float hum, float pressure, bool wifi, int mqttState) {
  if (!oledOk) return;
  oled.clearDisplay();
  oled.setTextColor(SSD1306_WHITE);

  // Linha de status
  oled.setTextSize(1);
  oled.setCursor(0, 0);
  oled.print(wifi ? "WiFi:OK" : "WiFi:--");
  oled.setCursor(66, 0);
  oled.print(mqttState == 1 ? "MQTT:OK" : mqttState == 2 ? "MQTT:SIM" : "MQTT:--");
  oled.drawFastHLine(0, 11, OLED_W, SSD1306_WHITE);

  // Medidas (faixa azul comeca em y=16; as 16 primeiras linhas sao amarelas)
  oled.setTextSize(2);
  oled.setCursor(0, 16);
  if (isnan(temp)) oled.print("T --");
  else oled.printf("T %.1f C", temp);
  oled.setCursor(0, 32);  // (umidade)
  if (isnan(hum)) oled.print("U --");
  else oled.printf("U %.0f %%", hum);
  oled.setCursor(0, 48);
  if (isnan(pressure)) oled.print("P --");
  else oled.printf("P %.0fhPa", pressure);

  oled.display();
}

// seq persistido: apos reboot continua depois do ultimo valor possivel,
// para nao repetir (device, seq) e quebrar a deduplicacao no Flink.
void seqBegin() {
  prefs.begin("estacao", false);
  uint32_t last = prefs.getUInt("seq", 0);
  seq = last + SEQ_SAVE_EVERY;
  prefs.putUInt("seq", seq);
}

// ---------- Wi-Fi ----------
bool connectWifi() {
  Serial.printf("Wi-Fi: conectando a '%s'", WIFI_SSID);
  WiFi.mode(WIFI_STA);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  uint32_t t0 = millis();
  while (WiFi.status() != WL_CONNECTED && millis() - t0 < WIFI_TIMEOUT_MS) {
    delay(500);
    Serial.print(".");
  }
  if (WiFi.status() == WL_CONNECTED) {
    Serial.printf(" OK | IP %s | RSSI %d dBm\n", WiFi.localIP().toString().c_str(), WiFi.RSSI());
    return true;
  }
  Serial.println(" FALHOU");
  return false;
}

// ---------- NTP ----------
bool syncNtp() {
  Serial.print("NTP: sincronizando");
  configTime(0, 0, "pool.ntp.org", "time.google.com");  // UTC
  uint32_t t0 = millis();
  while (time(nullptr) < NTP_VALID_AFTER && millis() - t0 < NTP_TIMEOUT_MS) {
    delay(500);
    Serial.print(".");
  }
  time_t now = time(nullptr);
  if (now >= NTP_VALID_AFTER) {
    Serial.print(" OK | ");
    printIso(now);
    Serial.printf(" (epoch %lu)\n", (unsigned long)now);
    return true;
  }
  Serial.println(" FALHOU (sem relogio valido, ts nao sera confiavel)");
  return false;
}

// ---------- MQTT ----------
#if MQTT_ENABLED
bool mqttConnect() {
  if (mqtt.connected()) return true;
  Serial.print("MQTT: conectando ao IoT Core...");
  if (mqtt.connect(DEVICE_ID)) {  // clientId = nome do thing (exigido pela politica)
    Serial.println(" OK");
    return true;
  }
  Serial.printf(" FALHOU (state=%d)\n", mqtt.state());
  // state=-2 e falha de TCP/TLS; o mbedTLS diz a causa (CA, certificado, chave, DNS)
  char err[128];
  int code = net.lastError(err, sizeof(err));
  if (code != 0) Serial.printf("  TLS: %d %s\n", code, err);
  return false;
}
#endif

// ---------- Payload ----------
// Campos invalidos (NaN) sao omitidos, nunca enviados como zero.
int buildPayload(char* buf, size_t n, uint32_t s, time_t ts,
                 float p, float tb, float td, float h) {
  int len = snprintf(buf, n, "{\"device\":\"%s\",\"ts\":%lu,\"seq\":%lu",
                     DEVICE_ID, (unsigned long)ts, (unsigned long)s);
  if (!isnan(p))  len += snprintf(buf + len, n - len, ",\"pressure_hpa\":%.1f", p);
  if (!isnan(tb)) len += snprintf(buf + len, n - len, ",\"temp_bmp\":%.1f", tb);
  if (!isnan(td)) len += snprintf(buf + len, n - len, ",\"temp_dht\":%.1f", td);
  if (!isnan(h))  len += snprintf(buf + len, n - len, ",\"humidity\":%.0f", h);
  len += snprintf(buf + len, n - len, "}");
  return len;
}

void setup() {
  Serial.begin(115200);
  delay(1000);
  Serial.println("\n=== Estacao IoT ===");
  Serial.printf("Device: %s | MQTT: %s\n", DEVICE_ID, MQTT_ENABLED ? "ligado" : "simulado (so Serial)");

  Wire.begin(SDA_PIN, SCL_PIN);
  bmpOk = bmp.begin();
  Serial.println(bmpOk ? "BMP180 OK" : "ERRO: BMP180 nao encontrado");
  dht.begin();

  Wire1.begin(OLED_SDA_PIN, OLED_SCL_PIN);

  // Scanner I2C: lista os enderecos que respondem de verdade
  Serial.print("I2C scan (Wire  21/22):");
  for (uint8_t a = 1; a < 127; a++) {
    Wire.beginTransmission(a);
    if (Wire.endTransmission() == 0) Serial.printf(" 0x%02X", a);
  }
  Serial.println();
  Serial.print("I2C scan (Wire1 25/26):");
  for (uint8_t a = 1; a < 127; a++) {
    Wire1.beginTransmission(a);
    if (Wire1.endTransmission() == 0) Serial.printf(" 0x%02X", a);
  }
  Serial.println();

  oledOk = oled.begin(SSD1306_SWITCHCAPVCC, OLED_ADDR);
  Serial.println(oledOk ? "OLED OK" : "ERRO: OLED nao encontrado (0x3C)");
  if (oledOk) {
    oled.clearDisplay();
    oled.setTextSize(1);
    oled.setTextColor(SSD1306_WHITE);
    oled.setCursor(0, 0);
    oled.println("Estacao IoT");
    oled.println("Conectando...");
    oled.display();
  }

  seqBegin();
  Serial.printf("seq inicial: %lu\n", (unsigned long)seq);

  snprintf(topic, sizeof(topic), "estacao/%s/telemetria", DEVICE_ID);
  Serial.printf("Topico: %s\n", topic);

  if (connectWifi()) syncNtp();

#if MQTT_ENABLED
  net.setCACert(CA_CERT);
  net.setCertificate(CLIENT_CERT);
  net.setPrivateKey(CLIENT_KEY);
  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(512);
  mqtt.setKeepAlive(60);
#endif
}

void loop() {
#if MQTT_ENABLED
  mqtt.loop();
#endif

  if (millis() - lastPublish < PUBLISH_INTERVAL_MS) {
    delay(10);
    return;
  }
  lastPublish = millis();

  // Reconexao: Wi-Fi e, se necessario, relogio
  bool online = (WiFi.status() == WL_CONNECTED);
  if (!online) {
    Serial.println("[OFFLINE] Wi-Fi caiu, tentando reconectar");
    WiFi.reconnect();
  }
  time_t now = time(nullptr);
  if (online && now < NTP_VALID_AFTER) {
    syncNtp();
    now = time(nullptr);
  }

  // Leituras
  float pressure = NAN, tempBmp = NAN;
  if (bmpOk) {
    pressure = bmp.readPressure() / 100.0;
    tempBmp = bmp.readTemperature();
  }
  float tempDht = dht.readTemperature();
  float hum = dht.readHumidity();
  if (isnan(tempDht) || isnan(hum) || (tempDht == 0 && hum == 0)) {
    tempDht = NAN;  // falha de leitura: campos omitidos
    hum = NAN;
  }

  // seq incrementa mesmo offline: a lacuna mostra as mensagens perdidas
  uint32_t mySeq = seq++;
  if (seq % SEQ_SAVE_EVERY == 0) prefs.putUInt("seq", seq);

  char payload[256];
  buildPayload(payload, sizeof(payload), mySeq, now, pressure, tempBmp, tempDht, hum);

  Serial.print("[");
  printIso(now);
  Serial.printf("] rssi=%d heap=%u\n", online ? WiFi.RSSI() : 0, ESP.getFreeHeap());
  Serial.printf("  %s\n  %s\n", topic, payload);

  int mqttState = 2;  // simulado
#if MQTT_ENABLED
  if (online && now >= NTP_VALID_AFTER && mqttConnect()) {
    bool ok = mqtt.publish(topic, payload);
    Serial.println(ok ? "  -> publicado" : "  -> FALHA ao publicar");
  } else {
    Serial.println("  -> descartado (sem conexao ou sem relogio valido)");
  }
  mqttState = mqtt.connected() ? 1 : 0;
#else
  Serial.println(online ? "  -> [SIMULADO] nao enviado" : "  -> [SIMULADO] offline");
#endif

  // Temperatura: BMP180 (mais preciso), com DHT11 como reserva
  float tShow = !isnan(tempBmp) ? tempBmp : tempDht;
  drawDisplay(tShow, hum, pressure, online, mqttState);
}

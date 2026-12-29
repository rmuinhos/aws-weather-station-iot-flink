// Teste de bancada: ESP32 + BMP180 (I2C) + DHT11
// Bibliotecas: "Adafruit BMP085 Library" e "DHT sensor library" (Adafruit)
// Serial Monitor: 115200 baud

#include <Wire.h>
#include <Adafruit_BMP085.h>
#include <DHT.h>

#define SDA_PIN 21
#define SCL_PIN 22
#define DHT_PIN 4
#define DHT_TYPE DHT11

Adafruit_BMP085 bmp;
DHT dht(DHT_PIN, DHT_TYPE);

void i2cScan() {
  Serial.println("Scan I2C...");
  int found = 0;
  for (uint8_t addr = 1; addr < 127; addr++) {
    Wire.beginTransmission(addr);
    if (Wire.endTransmission() == 0) {
      Serial.printf("  dispositivo em 0x%02X\n", addr);
      found++;
    }
  }
  if (!found) Serial.println("  nenhum dispositivo (cheque SDA/SCL/alimentacao)");
}

void setup() {
  Serial.begin(115200);
  delay(1000);
  Wire.begin(SDA_PIN, SCL_PIN);
  i2cScan();

  if (!bmp.begin()) {
    Serial.println("ERRO: BMP180 nao encontrado (esperado 0x77)");
  } else {
    Serial.println("BMP180 OK");
  }

  dht.begin();
  Serial.println("DHT11 iniciado");
}

void loop() {
  float pressure_hpa = bmp.readPressure() / 100.0;
  float temp_bmp = bmp.readTemperature();
  float temp_dht = dht.readTemperature();
  float humidity = dht.readHumidity();

  Serial.printf("P=%.1f hPa | T_bmp=%.1f C | ", pressure_hpa, temp_bmp);
  if (isnan(temp_dht) || isnan(humidity)) {
    Serial.println("DHT11: falha de leitura (campo seria omitido)");
  } else {
    Serial.printf("T_dht=%.1f C | UR=%.0f %% | diff=%.1f C\n",
                  temp_dht, humidity, fabsf(temp_bmp - temp_dht));
  }

  delay(2000);  // DHT11 exige no minimo 1 s entre leituras
}

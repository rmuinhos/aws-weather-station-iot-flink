#pragma once
// Modelo de secrets.h. Copie para secrets.h e preencha.
// secrets.h esta no .gitignore e NAO deve ir para o repositorio.

// --- Wi-Fi (2,4 GHz; o ESP32 nao usa 5 GHz) ---
#define WIFI_SSID "SEU_SSID"
#define WIFI_PASS "SUA_SENHA"

// --- Identidade (igual ao nome do thing no IoT Core) ---
#define DEVICE_ID "estacao-01"

// --- Endpoint AWS IoT Core (so usado com MQTT_ENABLED 1) ---
// terraform output iot_endpoint  (ou: aws iot describe-endpoint --endpoint-type iot:Data-ATS)
#define MQTT_HOST "xxxxxxxxxxxxxx-ats.iot.us-east-1.amazonaws.com"
#define MQTT_PORT 8883

// --- Certificados (so usados com MQTT_ENABLED 1) ---
// Amazon Root CA 1
static const char CA_CERT[] PROGMEM = R"EOF(
-----BEGIN CERTIFICATE-----
COLE_AQUI_O_AMAZON_ROOT_CA_1
-----END CERTIFICATE-----
)EOF";

// Certificado do dispositivo
static const char CLIENT_CERT[] PROGMEM = R"EOF(
-----BEGIN CERTIFICATE-----
COLE_AQUI_O_CERTIFICADO_DO_DEVICE
-----END CERTIFICATE-----
)EOF";

// Chave privada do dispositivo (certs/<device>/device.key, gerada por scripts/new-device-csr.ps1)
// Cole o arquivo inteiro, com as linhas BEGIN/END (PKCS#8: "BEGIN PRIVATE KEY").
static const char CLIENT_KEY[] PROGMEM = R"EOF(
-----BEGIN PRIVATE KEY-----
COLE_AQUI_A_CHAVE_PRIVADA
-----END PRIVATE KEY-----
)EOF";

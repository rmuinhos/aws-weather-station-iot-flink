# Setup do circuito: ESP32 + BMP180 + DHT11

Documento de bancada da estação meteorológica IoT (Fase 1 do piloto de stream processing). Complementa o `PROJECT_CONTEXT.md`.

**Status:** circuito montado e validado. Os dois sensores leem corretamente no `sensor_test.ino`.

## 1. Componentes

| Item | Detalhe |
|---|---|
| Microcontrolador | ESP32 DevKit V1 (placa no Arduino IDE: *DOIT ESP32 DEVKIT V1* ou *ESP32 Dev Module*) |
| BMP180 | Pressão + temperatura, I2C, endereço `0x77`, 3,3 V |
| DHT11 | Umidade + temperatura, componente azul de **4 pinos** (sem placa) |
| Resistor | **10 kΩ** (pull-up do DATA do DHT11) |
| Protoboard e jumpers | Protoboard larga: o DevKit V1 de 30 pinos ocupa os dois lados de uma protoboard pequena |

## 2. Ligações

Tudo alimentado em **3V3** (nunca no VIN, que é 5 V do USB).

### BMP180 (I2C)

| BMP180 | ESP32 DevKit V1 |
|---|---|
| VCC | 3V3 |
| GND | GND |
| SDA | D21 (GPIO 21) |
| SCL | D22 (GPIO 22) |

> Confira a serigrafia do módulo: algumas placas de BMP180 esperam 5 V no pino VIN por causa de um regulador embutido. A ligação em 3V3 funcionou neste projeto.

### DHT11 (4 pinos, sem placa)

Segure o sensor com a **grade (frente) virada para você** e os pinos para baixo. Da esquerda para a direita:

| Pino | Função | Liga em |
|---|---|---|
| 1 | VCC | 3V3 |
| 2 | DATA | D4 (GPIO 4) |
| 3 | NC (não usado) | nada |
| 4 | GND | GND |

**Pull-up obrigatório:** resistor de **10 kΩ entre o pino 2 (DATA) e o 3V3**.

## 3. Diagrama

```
                 ESP32 DevKit V1
              +------------------+
   3V3 -------| 3V3          D21 |------- SDA  (BMP180)
   GND -------| GND          D22 |------- SCL  (BMP180)
              |               D4 |------+---- DATA (DHT11 pino 2)
              +------------------+      |
                                        |
   3V3 ----[ 10 kΩ ]--------------------+

   BMP180:  VCC -> 3V3 | GND -> GND | SDA -> D21 | SCL -> D22
   DHT11:   pino 1 -> 3V3 | pino 2 -> D4 (+ pull-up) | pino 3 -> NC | pino 4 -> GND
```

## 4. Por que esses pinos

- **GPIO 21 / 22:** pinos I2C padrão do ESP32 (`Wire.begin()`).
- **GPIO 4:** não é pino de boot (strapping) nem somente-entrada, então não atrapalha o upload nem a partida da placa.

## 5. Software de teste

- **Arduino IDE 1.8.19**, placa *ESP32 Dev Module*, 115200 baud.
- Bibliotecas: **Adafruit BMP085 Library** (suporta o BMP180), **DHT sensor library** (Adafruit), com as dependências **Adafruit BusIO** e **Adafruit Unified Sensor**.
- Sketch: `sensor_test.ino` (scan I2C + leitura dos dois sensores a cada 2 s).

## 6. Resultado esperado e validação

Saída real da bancada:

```
P=915.7 hPa | T_bmp=27.4 C | T_dht=27.1 C | UR=72 % | diff=0.3 C
```

| Verificação | Esperado |
|---|---|
| Scan I2C | dispositivo em `0x77` |
| Diferença entre as temperaturas | ≤ 2 °C (o limiar da regra de qualidade é 4 °C) |
| Umidade | valor plausível (40–80%) |
| Pressão | estável, variação de décimos de hPa |

## 7. Problemas encontrados e soluções

| Sintoma | Causa | Solução |
|---|---|---|
| `Adafruit_BMP085.h: No such file or directory` | Biblioteca não instalada | Instalar *Adafruit BMP085 Library* pelo Gerenciador de Bibliotecas, com **Install all** nas dependências |
| DHT11 lendo `0.0 °C / 0 %` (e não `NaN`) | Linha DATA sem pull-up ou mal ligada | Resistor de 10 kΩ entre DATA e 3V3, e conferir o pino 2 (não o 3) |

**Dica de robustez no sketch:** tratar `0 °C` e `0 %` simultâneos como falha de leitura:

```cpp
if (isnan(temp_dht) || isnan(humidity) || (temp_dht == 0 && humidity == 0)) {
```

## 8. Cuidados de medição

- Afastar os sensores do ESP32 (10–15 cm de cabo): o aquecimento da placa enviesa temperatura e umidade.
- Se for ao ar livre, abrigar o conjunto da chuva e do sol direto.
- O DHT11 tem precisão baixa (±2 °C, ±5% UR) e exige no mínimo 1 s entre leituras. No projeto ele serve também como dado imperfeito para a regra de qualidade.
- Se o sensor esquentar ao ligar, VCC e GND estão invertidos: desligar imediatamente.

## 9. Próximos passos

1. Wi-Fi + NTP no firmware.
2. Publicação MQTT/TLS no AWS IoT Core com o payload do contrato (`device`, `ts`, `seq`, `pressure_hpa`, `temp_bmp`, `temp_dht`, `humidity`).
3. *Thing*, certificado X.509 e política de menor privilégio no IoT Core.

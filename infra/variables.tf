variable "region" {
  description = "Regiao AWS do piloto."
  type        = string
  default     = "us-east-1"
}

variable "aws_profile" {
  description = "Perfil do AWS CLI. null = cadeia padrao de credenciais (AWS_PROFILE, variaveis de ambiente, SSO)."
  type        = string
  default     = null
}

variable "iam_role_suffix" {
  description = "Sufixo opcional nos nomes dos papeis IAM (algumas contas corporativas exigem)."
  type        = string
  default     = ""
}

variable "iam_permissions_boundary_arn" {
  description = "ARN opcional de permissions boundary aplicada a todos os papeis IAM."
  type        = string
  default     = null
}

variable "env" {
  description = "Ambiente (sufixo dos nomes)."
  type        = string
  default     = "lab"
}

variable "owner" {
  description = "Responsavel pelos recursos (tag Owner)."
  type        = string
  default     = "lab-owner"
}

variable "budget_limit_usd" {
  description = "Limite mensal do orcamento do projeto, em USD."
  type        = number
  default     = 30
}

variable "devices" {
  description = "Nomes dos things (= DEVICE_ID do firmware = client ID MQTT). Cada um precisa de certs/<nome>/device.csr."
  type        = set(string)
  default     = ["estacao-01", "estacao-02"]

  validation {
    condition     = alltrue([for d in var.devices : can(regex("^[a-zA-Z0-9_-]{1,64}$", d))])
    error_message = "Nomes de dispositivo: letras, numeros, '_' ou '-', ate 64 caracteres."
  }
}

variable "raw_shard_count" {
  description = "Shards do stream raw (modo provisioned). Cada shard custa ~US$ 0,015/h."
  type        = number
  default     = 1
}

variable "firehose_buffer_seconds" {
  description = "Intervalo maximo do buffer do Firehose (60-900 s). Menor = dado mais fresco e mais arquivos pequenos."
  type        = number
  default     = 300

  validation {
    condition     = var.firehose_buffer_seconds >= 60 && var.firehose_buffer_seconds <= 900
    error_message = "firehose_buffer_seconds deve estar entre 60 e 900."
  }
}

variable "budget_email" {
  description = "E-mail que recebe os alertas de custo."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_email))
    error_message = "budget_email deve ser um e-mail valido."
  }
}

variable "flink_session" {
  description = "Liga a sessao de streaming: true inicia a aplicacao Flink (~US$ 0,23/h). Padrao false = parada."
  type        = bool
  default     = false
}

variable "flink_watermark_seconds" {
  description = "Atraso maximo tolerado (fora de ordem) no watermark do Flink, em segundos."
  type        = number
  default     = 30
}

# ---------- Regras de alerta (Passo 7a) ----------

variable "alert_email" {
  description = "E-mail dos alertas. Vazio = usa o budget_email."
  type        = string
  default     = null
}

variable "alert_cooldown_minutes" {
  description = "Intervalo minimo entre dois e-mails do mesmo tipo para a mesma estacao."
  type        = number
  default     = 60
}

variable "pressure_window_minutes" {
  description = "Janela da regra de tendencia de pressao (minutos). Producao: 180. Teste: 15."
  type        = number
  default     = 180
}

variable "pressure_drop_hpa" {
  description = "Queda (maximo da janela menos media atual) que dispara o alerta, em hPa. Producao: 3."
  type        = number
  default     = 3
}

variable "temp_diff_c" {
  description = "Diferenca |temp_bmp - temp_dht| que marca uma leitura como suspeita, em graus C."
  type        = number
  default     = 4
}

variable "temp_diff_min_count" {
  description = "Leituras suspeitas numa janela de 5 min para disparar o alerta (filtra leitura isolada)."
  type        = number
  default     = 3
}

variable "silence_minutes" {
  description = "Minutos sem leituras de uma estacao para o alerta de estacao silenciosa (Passo 7b). Teste: 3."
  type        = number
  default     = 10
}

# ---------- Leitura da fonte e reprocessamento (Passo 8) ----------

variable "flink_empty_fetch_interval" {
  description = "Pausa do leitor Kinesis do Flink depois de um GetRecords vazio (ex.: '2 s'). Padrao do conector: 250 ms."
  type        = string
  default     = "2 s"
}

variable "flink_start_position" {
  description = "Onde o job comeca a ler o stream raw ao iniciar: LATEST, TRIM_HORIZON ou AT_TIMESTAMP."
  type        = string
  default     = "LATEST"

  validation {
    condition     = contains(["LATEST", "TRIM_HORIZON", "AT_TIMESTAMP"], var.flink_start_position)
    error_message = "Use LATEST, TRIM_HORIZON ou AT_TIMESTAMP."
  }
}

variable "flink_start_timestamp" {
  description = "Instante inicial com AT_TIMESTAMP, ISO-8601 com fuso (ex.: 2026-12-29T15:00:00.000Z)."
  type        = string
  default     = ""
}

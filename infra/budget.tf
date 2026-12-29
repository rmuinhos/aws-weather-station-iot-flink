# Orcamento mensal do projeto, filtrado pela tag Project=estacao-iot.
#
# Limitacoes que valem saber:
# - Dados de custo do Billing atrasam ate ~24 h; o alerta nao e instantaneo.
# - So entra custo de recurso com a tag. Recurso criado fora do Terraform sem a tag fica de fora.
# - O Budget alerta, nao bloqueia. A protecao real contra o Flink esquecido e destruir/parar o app.
resource "aws_budgets_budget" "project" {
  name         = "${local.name_prefix}-budget-${var.env}"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_limit_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name = "TagKeyValue"
    # Formato exigido pela API: user:<chave>$<valor>
    values = [join("$", ["user:Project", local.project])]
  }

  # Alertas sobre custo real
  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.budget_email]
    }
  }

  # Alerta antecipado: a previsao do mes passa do limite
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }
}

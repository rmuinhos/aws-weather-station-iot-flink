locals {
  project    = "estacao-iot"
  account_id = data.aws_caller_identity.current.account_id

  # Prefixo de nomes: estacao-<recurso>-<env>
  name_prefix = "estacao"

  # Contas corporativas as vezes exigem sufixo no nome dos papeis IAM e/ou uma
  # permissions boundary. Ambos sao opcionais (variaveis); vazio/null = sem restricao.
  iam_role_suffix          = var.iam_role_suffix
  iam_permissions_boundary = var.iam_permissions_boundary_arn

  # A tag Project precisa estar ativada como "cost allocation tag" (Billing > Cost allocation tags)
  # para o Budget conseguir filtrar o custo do projeto por ela.
  tags = {
    Project     = local.project
    Owner       = var.owner
    Environment = var.env
    ManagedBy   = "terraform"
  }
}

data "aws_caller_identity" "current" {}

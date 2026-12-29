# Credenciais e CA bundle do proxy corporativo vem do perfil do AWS CLI (~/.aws/config),
# nunca deste codigo.
provider "aws" {
  region  = var.region
  profile = var.aws_profile

  # Aplicadas a todo recurso que aceita tags. O Budget filtra pela tag Project,
  # que ja esta ativa como cost allocation tag na organizacao.
  default_tags {
    tags = local.tags
  }
}

# Versoes fixadas: o .terraform.lock.hcl (versionado) trava o hash exato do provider.
terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
    # Empacota o codigo das Lambdas em zip (Passo 4)
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.7"
    }
  }

  # Estado local (decisao da POC). Para migrar para S3 depois:
  # backend "s3" { bucket = "...", key = "estacao-iot/lab.tfstate", region = "us-east-1", use_lockfile = true }
}

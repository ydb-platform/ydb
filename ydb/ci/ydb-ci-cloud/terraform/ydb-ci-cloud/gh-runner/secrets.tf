resource "yandex_lockbox_secret" "secrets" {
  name        = "gh-runner-secrets"
  description = "Secrets for Managed services, like Clickhouse"
}

resource "yandex_lockbox_secret" "github-secrets" {
  name        = "gh-runner-secrets-github-secrets"
  description = "Lockbox for GitHub Tokens and keys. All versions are updated by hands."
}

resource "yandex_lockbox_secret" "github-webhook-secret" {
  name        = "gh-runner-secrets-github-webhook"
  description = "GitHub webhook HMAC secret. The payload is managed outside Terraform."
}

data "yandex_lockbox_secret" "github-webhook-version" {
  secret_id = yandex_lockbox_secret.github-webhook-secret.id

  lifecycle {
    postcondition {
      condition     = try(toset(self.current_version[0].payload_entry_keys) == toset(["GH_WEBHOOK_SECRET"]), false)
      error_message = "The gh-runner-secrets-github-webhook Lockbox must have a current version containing only GH_WEBHOOK_SECRET."
    }
  }
}

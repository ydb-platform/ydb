resource "yandex_iam_service_account" "s3-ydb-gh-runner-mirror" {
  name        = "s3-ydb-gh-runner-mirror"
  description = "Publishes packages to the GitHub Actions runner mirror"
}

resource "yandex_iam_service_account_static_access_key" "s3-ydb-gh-runner-mirror" {
  service_account_id = yandex_iam_service_account.s3-ydb-gh-runner-mirror.id
  description        = "Static access key for the runner mirror publisher"
}

resource "yandex_lockbox_secret" "s3-ydb-gh-runner-mirror-sa" {
  name        = "s3-ydb-gh-runner-mirror-sa"
  description = "S3 credentials for the runner mirror publisher"
}

resource "yandex_lockbox_secret_version" "s3-ydb-gh-runner-mirror-sa" {
  secret_id = yandex_lockbox_secret.s3-ydb-gh-runner-mirror-sa.id

  entries {
    key        = "access_key"
    text_value = yandex_iam_service_account_static_access_key.s3-ydb-gh-runner-mirror.access_key
  }
  entries {
    key        = "secret_key"
    text_value = yandex_iam_service_account_static_access_key.s3-ydb-gh-runner-mirror.secret_key
  }
}

resource "yandex_storage_bucket" "ydb-gh-runner-mirror" {
  bucket = "ydb-gh-runner-mirror"

  access_key = yandex_iam_service_account_static_access_key.s3-ydb-gh-logs.access_key
  secret_key = yandex_iam_service_account_static_access_key.s3-ydb-gh-logs.secret_key

  grant {
    permissions = ["READ", "WRITE"]
    type        = "CanonicalUser"
    id          = yandex_iam_service_account.s3-ydb-gh-runner-mirror.id
  }
}

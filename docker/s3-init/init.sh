#!/bin/bash
set -euo pipefail

ensure_bucket() {
  local bucket="$1"
  if ! awslocal s3api head-bucket --bucket "$bucket" >/dev/null 2>&1; then
    awslocal s3 mb "s3://$bucket"
  fi
}

ensure_bucket warehouse
ensure_bucket checkpoints

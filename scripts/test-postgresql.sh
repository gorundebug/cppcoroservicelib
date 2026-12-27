#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/dependency-proxy-env.sh

export CPPCORO_BUILD_TARGET=${CPPCORO_BUILD_TARGET:-cppcoroservicelib_transaction_postgres_test}
export CPPCORO_TEST_REGEX=${CPPCORO_TEST_REGEX:-^$CPPCORO_BUILD_TARGET$}
export CPPCORO_POSTGRES_NETWORK="cppcoroservicelib-postgresql-$$"
image=${POSTGRES_IMAGE:-${DEPENDENCY_DOCKER_REGISTRY:-docker.io}/library/postgres:16.4-bookworm}
server=
cleanup() {
  if [[ -n "$server" ]]; then docker stop "$server" >/dev/null; fi
  docker network rm "$CPPCORO_POSTGRES_NETWORK" >/dev/null
}
docker network create "$CPPCORO_POSTGRES_NETWORK" >/dev/null
trap cleanup EXIT
server=$(docker run --detach --rm --network "$CPPCORO_POSTGRES_NETWORK" --network-alias postgres \
  --tmpfs /var/lib/postgresql/data -e POSTGRES_PASSWORD=test "$image")
for ((attempt = 0; ; attempt++)); do
  if docker exec "$server" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then break; fi
  if ((attempt == 60)); then echo "PostgreSQL did not start" >&2; exit 1; fi
  sleep 1
done
./scripts/test-conan.sh "${1:-Debug}"

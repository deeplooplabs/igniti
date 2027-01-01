#!/usr/bin/env bash
set -euo pipefail

usage() {
  printf 'Usage: mise run tag-modules -- <version> [--dry-run]\n' >&2
  exit 2
}

[[ $# -ge 1 ]] || usage
version="${1#v}"
dry_run=false
if [[ $# -eq 2 && "$2" == "--dry-run" ]]; then
  dry_run=true
elif [[ $# -ne 1 ]]; then
  usage
fi

if [[ ! "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  printf 'Invalid version %q; expected X.Y.Z (optionally prefixed with v)\n' "$1" >&2
  exit 2
fi

repo_root="$(git rev-parse --show-toplevel)"
cd "$repo_root"

# Release the root and contrib modules. Standalone example modules are runnable
# demos, not published artifacts, and have not received release tags.
modules=(
  "contrib/builtin"
  "contrib/cluster"
  "contrib/config"
  "contrib/grpc"
  "contrib/log/zap"
  "contrib/log/zerolog"
  "contrib/messaging"
  "contrib/registry"
  "contrib/schedule"
  "contrib/sql"
  "contrib/start"
  "contrib/telemetry"
  "contrib/web"
  "contrib/grpc/otel"
  "contrib/messaging/kafka"
  "contrib/messaging/otel"
  "contrib/messaging/topicbridge"
  "contrib/registry/redis"
  "contrib/sql/otel"
  "contrib/sql/starter"
  "contrib/web/otel"
  "contrib/web/starter"
  "contrib/messaging/kafka/starter"
)

tags=("v${version}")
for module in "${modules[@]}"; do
  if [[ ! -f "$module/go.mod" ]]; then
    printf 'Missing module file: %s/go.mod\n' "$module" >&2
    exit 1
  fi
  tags+=("${module}/v${version}")
done

if [[ -n "$(git status --porcelain)" ]]; then
  printf 'Refusing to release with a dirty working tree.\n' >&2
  exit 1
fi

git fetch --tags origin
upstream="$(git rev-parse --abbrev-ref --symbolic-full-name '@{upstream}')" || {
  printf 'Current branch has no upstream; push it before tagging.\n' >&2
  exit 1
}
head_commit="$(git rev-parse HEAD)"
upstream_commit="$(git rev-parse "$upstream")"
if [[ "$head_commit" != "$upstream_commit" ]]; then
  printf 'Push the current commit first: HEAD=%s, %s=%s\n' "$head_commit" "$upstream" "$upstream_commit" >&2
  exit 1
fi

# Preflight every tag before creating any, so collisions cannot leave a partial
# set of local tags. Existing tags are accepted only when they point at this HEAD.
for tag in "${tags[@]}"; do
  ref="refs/tags/${tag}"
  if git show-ref --verify --quiet "$ref"; then
    tagged_commit="$(git rev-parse "${ref}^{commit}")"
    if [[ "$tagged_commit" != "$head_commit" ]]; then
      printf 'Tag %s already points at %s, not HEAD %s.\n' "$tag" "$tagged_commit" "$head_commit" >&2
      exit 1
    fi
  fi
done

if [[ "$dry_run" == true ]]; then
  printf 'Would tag HEAD %s with:\n' "$head_commit"
  printf '  %s\n' "${tags[@]}"
  exit 0
fi

for tag in "${tags[@]}"; do
  ref="refs/tags/${tag}"
  if ! git show-ref --verify --quiet "$ref"; then
    git tag -a "$tag" "$head_commit" -m "$tag"
  fi
done

refs=()
for tag in "${tags[@]}"; do
  refs+=("refs/tags/${tag}")
done
git push --atomic origin "${refs[@]}"
printf 'Pushed %d release tags for %s.\n' "${#tags[@]}" "$version"

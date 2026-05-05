#!/usr/bin/env bash

set -euo pipefail

if [[ -z "${NPM_ID_TOKEN:-}" ]]; then
  echo "NPM_ID_TOKEN is required for trusted publishing" >&2
  exit 1
fi

release_kind="${NPM_RELEASE_KIND:-release}"
dist_tag="${NPM_DIST_TAG:-latest}"

package_name="$(node -p "require('./package.json').name")"
package_version="$(node -p "require('./package.json').version")"

if [[ "$release_kind" == "beta" ]]; then
  if [[ -z "${NPM_PUBLISH_VERSION:-}" ]]; then
    echo "NPM_PUBLISH_VERSION is required for beta releases" >&2
    exit 1
  fi

  npm version --no-git-tag-version "${NPM_PUBLISH_VERSION}"
  package_version="$(node -p "require('./package.json').version")"
fi

echo "Publishing ${package_name}@${package_version} with dist-tag ${dist_tag}"
npm pack --dry-run
npm publish --tag "${dist_tag}" --access public

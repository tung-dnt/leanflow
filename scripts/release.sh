#!/usr/bin/env bash
# Releases all three modules at one version: the tag vX.Y.Z for the root module, and pgstore/vX.Y.Z and
# sqlitestore/vX.Y.Z for pgstore and sqlitestore, whose go.mod files are set to require the root at the same version. The bump comes from the Conventional Commits since the last release
# (auto), or from the argument: patch, minor or major.
#
# Below v1, a breaking change is a minor bump. At v1 and above, a major bump would need a /vN module path, so it is
# refused.
set -euo pipefail

bump=${1:-auto}
last=$(git describe --tags --abbrev=0 --match 'v[0-9]*' 2>/dev/null || echo v0.0.0)
range=HEAD
[ "$last" = v0.0.0 ] || range="$last..HEAD"

notes=$(git log --format='- %s' "$range" | grep -v '^- chore(release):' || true)
if [ -z "$notes" ]; then
  echo "nothing to release since $last"
  exit 0
fi

IFS=. read -r major minor patch <<<"${last#v}"
if [ "$bump" = auto ]; then
  if git log --format=%B "$range" | grep -qE '^BREAKING CHANGE:|^[a-z]+(\([^)]*\))?!:'; then
    bump=major
  elif grep -qE '^- feat(\([^)]*\))?:' <<<"$notes"; then
    bump=minor
  elif grep -qE '^- (fix|perf)(\([^)]*\))?:' <<<"$notes"; then
    bump=patch
  else
    echo "no feat, fix or perf commit since $last: nothing to release"
    exit 0
  fi
  [ "$bump" = major ] && [ "$major" = 0 ] && bump=minor
fi

case $bump in
  major)
    echo "a major bump of v$major needs a /v$((major + 1)) module path: release it by hand" >&2
    exit 1
    ;;
  minor) version="v$major.$((minor + 1)).0" ;;
  patch) version="v$major.$minor.$((patch + 1))" ;;
  *)
    echo "unknown bump $bump: use auto, patch, minor or major" >&2
    exit 1
    ;;
esac

(cd pgstore && go mod edit -require "github.com/tung-dnt/leanflow@$version")
(cd sqlitestore && go mod edit -require "github.com/tung-dnt/leanflow@$version")

{
  echo "# Changelog"
  echo
  echo "## $version"
  echo
  echo "$notes"
  [ -f CHANGELOG.md ] && tail -n +2 CHANGELOG.md
} >CHANGELOG.next
mv CHANGELOG.next CHANGELOG.md

git add CHANGELOG.md pgstore/go.mod sqlitestore/go.mod
git commit -m "chore(release): $version"
git tag "$version"
git tag "pgstore/$version"
git tag "sqlitestore/$version"
git push origin HEAD:main "$version" "pgstore/$version" "sqlitestore/$version"
gh release create "$version" --title "$version" --notes "$notes"

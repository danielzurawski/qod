#!/usr/bin/env bash
#
# A stand-in for the GitHub CLI, for ReleaseGateScriptsSpec's runs of
# scripts/dev/fetch-qod-node-binaries.sh. It answers the calls the script makes from files under
# $FAKE_GH_ANSWERS:
#
#   gh run list --workflow=<w> ...       runs-<w>.json: the runs as gh's --json gives them (an array of
#                                        objects), through the call's own --jq filter, run by jq
#   gh run view <id> --json ...          that run's object in any runs-*.json, through the call's own
#                                        --jq filter
#   gh api .../actions/runs/<id>/artifacts...
#                                        artifacts-<id>: one kept artifact name per line
#   gh api .../actions/runs/<id> --jq f  that run's object in runs-<w>.json, with `path`
#                                        .github/workflows/<w> as the API gives it, through f
#   gh run download <id> ... -D <dir>    copies download-<id>/ into <dir>
set -euo pipefail
answers="${FAKE_GH_ANSWERS:?}"
case "$1 $2" in
  "run list")
    runs="$answers/runs-${3#--workflow=}.json"
    filter="."
    while [[ $# -gt 0 ]]; do
      if [[ "$1" == "--jq" ]]; then filter="$2"; fi
      shift
    done
    if [[ -f "$runs" ]]; then jq -r "$filter" "$runs"; fi
    ;;
  "run view")
    id="$3"
    filter="."
    while [[ $# -gt 0 ]]; do
      if [[ "$1" == "--jq" ]]; then filter="$2"; fi
      shift
    done
    shopt -s nullglob
    files=("$answers"/runs-*.json)
    if [[ ${#files[@]} -gt 0 ]]; then
      jq -rs --argjson id "$id" "[.[][] | select(.databaseId == \$id)][0] | $filter" "${files[@]}"
    fi
    ;;
  "api "*)
    if [[ "$2" == */artifacts* ]]; then
      id="$(sed -E 's#.*/runs/([0-9]+)/artifacts.*#\1#' <<<"$2")"
      cat "$answers/artifacts-$id" 2>/dev/null || true
    else
      id="$(sed -E 's#.*/runs/([0-9]+)$#\1#' <<<"$2")"
      filter="."
      while [[ $# -gt 0 ]]; do
        if [[ "$1" == "--jq" ]]; then filter="$2"; fi
        shift
      done
      shopt -s nullglob
      for f in "$answers"/runs-*.json; do
        w="${f##*/runs-}"
        w="${w%.json}"
        jq -r --argjson id "$id" --arg path ".github/workflows/$w" \
          ".[] | select(.databaseId == \$id) | . + {path: \$path} | $filter" "$f"
      done
    fi
    ;;
  "run download")
    id="$3"
    shift 3
    dest=""
    while [[ $# -gt 0 ]]; do
      if [[ "$1" == "-D" ]]; then dest="$2"; fi
      shift
    done
    cp -R "$answers/download-$id/." "$dest/"
    ;;
  *)
    echo "fake gh: unexpected call: gh $*" >&2
    exit 1
    ;;
esac

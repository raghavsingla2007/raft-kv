#!/usr/bin/env bash
# Checks that the headers of the committed generated files name exactly the
# generator versions in proto/VERSION (docs/PLAN.md §10). CI runs it, so
# stale codegen is caught without installing protoc in CI.
set -euo pipefail
cd "$(dirname "$0")/.."

want() { awk -v k="$1" '$1 == k { print $2 }' proto/VERSION; }
GO_GEN="$(want protoc-gen-go)"
GRPC_GEN="$(want protoc-gen-go-grpc)"
PROTOC="$(want protoc)"
if [ -z "$GO_GEN" ] || [ -z "$GRPC_GEN" ] || [ -z "$PROTOC" ]; then
	echo "proto/VERSION must list protoc-gen-go, protoc-gen-go-grpc and protoc"
	exit 1
fi

fail=0
# header FILE TOOL VERSION: FILE's header must have a "// <sep> TOOL VERSION"
# line for TOOL, and no other version for it.
header() {
	local file="$1" tool="$2" version="$3" got
	got="$(sed -n '1,20p' "$file" | awk -v t="$tool" '$1 == "//" && ($2 == t || ($2 == "-" && $3 == t)) { print ($2 == "-" ? $4 : $3) }')"
	if [ "$got" != "$version" ]; then
		echo "$file: $tool ${got:-missing} in the header, proto/VERSION says $version"
		fail=1
	fi
}

shopt -s nullglob
files=(proto/raftkv/v1/*.pb.go)
if [ "${#files[@]}" -eq 0 ]; then
	echo "no generated files under proto/"
	exit 1
fi
for f in "${files[@]}"; do
	case "$f" in
	*_grpc.pb.go) header "$f" protoc-gen-go-grpc "$GRPC_GEN" ;;
	*) header "$f" protoc-gen-go "$GO_GEN" ;;
	esac
	header "$f" protoc "$PROTOC"
done
if [ "$fail" -ne 0 ]; then
	echo "generated code does not match proto/VERSION: run make proto with the pinned generators"
	exit 1
fi
echo "generated headers match proto/VERSION (${#files[@]} files)"

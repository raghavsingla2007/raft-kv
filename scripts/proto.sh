#!/usr/bin/env bash
# Regenerates proto/raftkv/v1/*.pb.go (`make proto`) with the generator
# versions pinned in proto/VERSION, then checks the headers. The output is
# byte-identical to the committed files for the same versions.
set -euo pipefail
cd "$(dirname "$0")/.."

want() { awk -v k="$1" '$1 == k { print $2 }' proto/VERSION; }
GOBIN="$(go env GOBIN)"
GOBIN="${GOBIN:-$(go env GOPATH)/bin}"
for tool in protoc-gen-go protoc-gen-go-grpc; do
	if [ ! -x "$GOBIN/$tool" ]; then
		echo "$tool not found in $GOBIN; install the pinned versions:"
		echo "  go install google.golang.org/protobuf/cmd/protoc-gen-go@$(want protoc-gen-go)"
		echo "  go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(want protoc-gen-go-grpc)"
		exit 1
	fi
done
have_go="$("$GOBIN/protoc-gen-go" --version | awk '{print $2}')"
have_grpc="v$("$GOBIN/protoc-gen-go-grpc" --version | awk '{print $2}')"
if [ "$have_go" != "$(want protoc-gen-go)" ] || [ "$have_grpc" != "$(want protoc-gen-go-grpc)" ]; then
	echo "generator versions $have_go / $have_grpc differ from proto/VERSION"
	exit 1
fi
command -v protoc >/dev/null || { echo "protoc not found (brew install protobuf)"; exit 1; }

PATH="$GOBIN:$PATH" protoc -I proto \
	--go_out=proto --go_opt=paths=source_relative \
	--go-grpc_out=proto --go-grpc_opt=paths=source_relative \
	raftkv/v1/raftkv.proto
scripts/check-proto.sh

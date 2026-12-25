#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export BLOOD_CPU=generic
unset BLOOD_DB  # Use Blood’s checkout-local default, never a shared external store.
case "$(blood --version)" in
    'blood 0.0.23 '*) ;;
    *) echo 'Install Blood 0.0.23 to match the server ABI.' >&2; exit 1 ;;
esac

blood check --all-errors
blood lint plugins/
blood test --all-reaching
mkdir -p dist
outputs=()
for plugin in xb_blocklog; do
    file="dist/$plugin.so"
    blood build --release --emit dylib --state-type xb_api.HotPluginContext \
        "$plugin.on_event" -o "$file"
    strip --strip-unneeded "$file"
    # The host can query the ABI through on_event(0); a second export is optional.
    nm -D --defined-only "$file" | grep -E ' T xb_plugin_on_event$'
    outputs+=("$plugin.so")
done
cd dist
sha256sum "${outputs[@]}" > SHA256SUMS
sha256sum -c SHA256SUMS

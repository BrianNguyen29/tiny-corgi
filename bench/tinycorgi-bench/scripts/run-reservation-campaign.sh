#!/usr/bin/env bash
# Run one profile in a fresh daemon and retain the full chronology.
set -euo pipefail
umask 077
script_dir=$(dirname "$(realpath "${BASH_SOURCE[0]}")")
cli=$(realpath "${1:?tinycorgi binary}")
repo=$(realpath "${2:?pinned Cargo checkout}")
profile=${3:?cold-target or warm-dependencies}
mkdir "${4:?new output directory}"
out=$(realpath "$4")
case "$profile" in cold-target|warm-dependencies) ;; *) exit 64 ;; esac

scratch=$(mktemp -d "${RUNNER_TEMP:-/tmp}/tcr5.XXXXXX")
export TINYCORGI_SLICE="tinycorgi_r5_${scratch##*.}.slice"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
config="$scratch/host.toml"
cat > "$config" <<'TOML'
[host]
memory_reserve_mb = 1280
max_managed_memory_pct = 45

[policy]
on_daemon_unavailable = "fail"
TOML
cd "$repo"
test -z "$(git status --porcelain)"
command=(cargo +1.100.0 build --locked --offline --package tinycorgi -j 4)
{
    uname -r
    nproc
    awk '/^(MemTotal|MemAvailable|SwapTotal):/' /proc/meminfo
    rustc +1.100.0 -Vv
    git rev-parse HEAD 'HEAD^{tree}'
    sha256sum Cargo.lock
    printf 'profile=%s\nCARGO_INCREMENTAL=%s\nCARGO_PROFILE_DEV_DEBUG=%s\n' "$profile" "$CARGO_INCREMENTAL" "$CARGO_PROFILE_DEV_DEBUG"
    printf 'command='; printf '%q ' "${command[@]}"; printf '\n'
} > "$out/provenance.log"
"$cli" doctor --json > "$out/doctor.json"
if [[ "$profile" == warm-dependencies ]]; then
    CARGO_TARGET_DIR="$scratch/warm" timeout 240 "${command[@]}" > "$out/prebuild.log" 2>&1
fi
"$cli" daemon --socket "$scratch/sock" --db "$scratch/history.db" --config "$config" \
    --reservation-shadow "$out/shadow.jsonl" --reservation-shadow-profile "$profile-rust-1.100-w4" \
    > "$out/daemon.log" 2>&1 &
daemon_pid=$!
cleanup() {
    kill -TERM "$daemon_pid" 2>/dev/null || true
    wait "$daemon_pid" || true
    systemctl --user stop "$TINYCORGI_SLICE" || true
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
for _ in {1..100}; do
    [[ -S "$scratch/sock" ]] && break
    kill -0 "$daemon_pid"
    sleep .1
done
test -S "$scratch/sock"
for index in {1..51}; do
    if [[ "$profile" == cold-target ]]; then
        export CARGO_TARGET_DIR="$scratch/target-$index"
        test ! -e "$CARGO_TARGET_DIR"
    else
        export CARGO_TARGET_DIR="$scratch/warm"
        cargo +1.100.0 clean --locked --offline --package tinycorgi >> "$out/clean-warm.log" 2>&1
    fi
    status=0
    timeout --kill-after=10 250 "$cli" run --no-autostart --socket "$scratch/sock" --config "$config" \
        -- "${command[@]}" > "$out/build-$index.log" 2>&1 || status=$?
    printf '%s\t%s\t%s\n' "$index" "$status" "${CARGO_TARGET_DIR##*/}" >> "$out/exits.tsv"
    if [[ "$profile" == cold-target ]]; then rm -rf -- "$scratch/target-$index"; fi
    test -z "$(git status --porcelain)"
done
kill -TERM "$daemon_pid"
wait "$daemon_pid"
trap - EXIT
systemctl --user stop "$TINYCORGI_SLICE" || true
report_status=0
python3 "$script_dir/score-reservation-campaign.py" "$out/shadow.jsonl" > "$out/report.json" || report_status=$?
(cd "$out" && sha256sum shadow.jsonl doctor.json exits.tsv provenance.log report.json > evidence.sha256)
exit "$report_status"

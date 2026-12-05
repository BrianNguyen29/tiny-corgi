#!/usr/bin/env bash
set -euo pipefail

binary=$(realpath "$1")
out=$(realpath -m "$2")
fixture=$(realpath "$(dirname "$0")/managed-pressure-reference.py")
if [[ ${GITHUB_ACTIONS:-} != true || ${RUNNER_ENVIRONMENT:-} != github-hosted ]]; then
    printf 'This reference requires a disposable GitHub-hosted runner.\n' >&2
    exit 2
fi
umask 077
mkdir -m 700 "$out"
sha256sum "$binary" | awk '{ print $1 }' > "$out/binary.sha256"
{
    uname -r
    systemd-detect-virt || true
    lscpu | awk '/Hypervisor vendor|Virtualization type|^CPU\(s\):/'
    ls -l /dev/kvm || true
} | tee "$out/runner.txt"

if ! sudo -n test -c /dev/kvm; then
    printf 'Nested KVM is unavailable. Using the disposable runner VM.\n' | tee "$out/backend.txt"
    sudo -n loginctl enable-linger "$USER"
    sudo -n systemctl start "user@$(id -u).service"
    export XDG_RUNTIME_DIR="/run/user/$(id -u)"
    export DBUS_SESSION_BUS_ADDRESS="unix:path=$XDG_RUNTIME_DIR/bus"
    python3 "$fixture" "$binary" --out "$out/control"
    sudo -n swapoff -a
    python3 "$fixture" "$binary" --out "$out/host-oom" --host-oom
    exit
fi

vm=$(mktemp -d /tmp/tc58.XXXXXX)
port=52658
image=ubuntu-24.04-minimal-cloudimg-amd64.img
repository=https://cloud-images.ubuntu.com/minimal/releases/noble/release
sudo -n apt-get update -qq
sudo -n apt-get install -y --no-install-recommends qemu-system-x86 qemu-utils genisoimage
(
    cd "$vm"
    curl -fLsS --retry 2 --max-time 120 -O "$repository/$image"
    curl -fLsS --retry 2 --max-time 25 -O "$repository/SHA256SUMS"
    awk -v image="$image" '$2 == "*" image || $2 == image' SHA256SUMS | sha256sum -c
) | tee "$out/guest-image-check.log"
ssh-keygen -q -t ed25519 -N '' -f "$vm/guest"
{
    printf '%s\n' '#cloud-config' 'users:' '  - name: pressure' '    shell: /bin/bash' \
           '    sudo: ["ALL=(ALL) NOPASSWD:ALL"]' '    lock_passwd: true' '    ssh_authorized_keys:'
    printf '      - %s\n' "$(<"$vm/guest.pub")"
    printf '%s\n' 'ssh_pwauth: false' 'write_files:' '  - path: /etc/tinycorgi-ev057-disposable' \
           '    content: Disposable EV-058 guest' 'runcmd:' '  - [loginctl, enable-linger, pressure]' \
           '  - [mkdir, -p, /var/log/journal]' '  - [journalctl, --flush]'
} > "$vm/user-data"
printf 'instance-id: tc-ev058\nlocal-hostname: tc-ev058\n' > "$vm/meta-data"
genisoimage -quiet -output "$vm/seed.iso" -volid cidata -joliet -rock "$vm/user-data" "$vm/meta-data"
qemu-img create -f qcow2 -F qcow2 -b "$vm/$image" "$vm/guest.qcow2" 8G
sudo -n qemu-system-x86_64 -machine q35,accel=kvm -cpu host -smp 2 -m 3584 \
    -display none -vga none -smbios type=1,serial=ds=nocloud \
    -drive "file=$vm/guest.qcow2,if=virtio,format=qcow2" \
    -drive "file=$vm/seed.iso,if=virtio,format=raw,readonly=on" \
    -netdev "user,id=net0,hostfwd=tcp:127.0.0.1:$port-:22" -device virtio-net-pci,netdev=net0,romfile= \
    -monitor none -qmp "unix:$vm/qmp,server=on,wait=off" -serial "file:$out/serial.log" \
    -pidfile "$vm/qemu.pid" -daemonize
printf 'Nested hardware-accelerated KVM.\n' | tee "$out/backend.txt"
opts=(-i "$vm/guest" -o "UserKnownHostsFile=$vm/known-hosts" -o StrictHostKeyChecking=accept-new
      -o IdentitiesOnly=yes -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=7)
guest=(ssh -T -p "$port" "${opts[@]}" pressure@127.0.0.1)
cleanup() {
    if [[ -f "$vm/qemu.pid" ]]; then
        timeout 10 "${guest[@]}" 'sudo -n systemctl poweroff' || true
        if [[ -f "$vm/qemu.pid" ]]; then sudo -n kill -TERM "$(<"$vm/qemu.pid")" 2>/dev/null || true; fi
    fi
    if [[ -f "$out/serial.log" ]]; then sudo -n chown "$(id -u):$(id -g)" "$out/serial.log"; fi
}
trap cleanup EXIT
ready=0
for _ in $(seq 1 18); do
    if timeout 8 "${guest[@]}" 'test -f /etc/tinycorgi-ev057-disposable'; then ready=1; break; fi
    sleep 2
done
test "$ready" = 1
"${guest[@]}" 'cloud-init status --wait; uname -r; systemd-detect-virt --vm; sudo -n sysctl -w kernel.printk="7 4 1 7"; install -d -m 700 ~/ev058/bin'
scp -q -P "$port" "${opts[@]}" "$binary" pressure@127.0.0.1:ev058/tinycorgi
scp -q -P "$port" "${opts[@]}" "$fixture" pressure@127.0.0.1:ev058/reference.py
scp -q -P "$port" "${opts[@]}" /usr/bin/git pressure@127.0.0.1:ev058/bin/git
"${guest[@]}" 'sudo -n swapoff -a; $HOME/ev058/bin/git --version; $HOME/ev058/tinycorgi --version; sha256sum $HOME/ev058/tinycorgi' | tee "$out/guest.txt"
for arm in control host-oom; do
    flag=''
    if [[ $arm = host-oom ]]; then flag=--host-oom; fi
    code=0
    timeout 210 "${guest[@]}" "cd ~/ev058 && PATH=\"\$PWD/bin:\$PATH\" python3 reference.py ./tinycorgi --out $arm $flag" | tee "$out/$arm.console.log" || code=$?
    printf '%s\n' "$code" > "$out/$arm.exit"
    mkdir -m 700 "$out/$arm"
    timeout 15 "${guest[@]}" "cd ~/ev058/$arm && tar --ignore-failed-read -cf - timeline.jsonl host.toml baseline.json victim.py victim-diagnosis.json history.db daemon.log" | tar -xf - -C "$out/$arm" || true
    if [[ $code != 0 ]]; then
        tail -40 "$out/serial.log" || true
        exit "$code"
    fi
done

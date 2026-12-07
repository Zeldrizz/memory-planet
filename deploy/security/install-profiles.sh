#!/bin/sh
# Loaded once on every application node before parser containers can start.
set -eu
umask 022

profile_dir=/host/seccomp/memoryplanet
if [ ! -r /sys/kernel/security/apparmor/profiles ]; then
    echo 'AppArmor is required on application nodes.' >&2
    exit 1
fi
mkdir -p "$profile_dir"

install_immutable() {
    source_file=$1
    installed_file=$2
    if [ -e "$installed_file" ]; then
        if ! cmp -s "$source_file" "$installed_file"; then
            echo 'The installed sandbox profile differs; bump its version.' >&2
            exit 1
        fi
        return
    fi
    temporary_file=$(mktemp "$profile_dir/.profile.XXXXXX")
    trap 'rm -f "$temporary_file"' EXIT HUP INT TERM
    install -m 0644 "$source_file" "$temporary_file"
    mv "$temporary_file" "$installed_file"
    trap - EXIT HUP INT TERM
}

# A policy change gets a new name, then workers roll out with that version.
install_immutable /profiles/worker-v1.json "$profile_dir/worker-v1.json"
install_immutable /profiles/memoryplanet-worker.apparmor "$profile_dir/worker-v1.apparmor"
apparmor_parser --replace --skip-cache "$profile_dir/worker-v1.apparmor"
grep -Fxq 'memoryplanet-worker-v1 (enforce)' /sys/kernel/security/apparmor/profiles
touch /tmp/profiles-ready
# Profiles persist on the node. Keeping the Pod lets Helm wait for every node.
exec sleep infinity

#!/bin/bash

##############################################################################################################
# RPI installer
#
# Installs on a Raspberry Pi. Supported models: Pi 4, Pi 5, Pi Zero 2 W.
#
# This script installs / updates Expidite's RpiCore code according to the ~/.expidite/system.cfg file.
# This script is also called from crontab on reboot to restart RpiCore (if auto-start is enabled).
# It is safe to re-run this script multiple times.
#
# Pre-requisites:
# - system.cfg file must exist in the ~/.expidite directory
# - keys.env file must exist in the ~/.expidite directory
# - SSH enabled on the RPi
# - SSH keys for the user's code repository must exist in the ~/.expidite directory if using a private
#   repository.
#
# See the "Main script" section at the end of this file for an overview of what it does.
#
# Called with an os_update argument (the weekly cron entry) it also updates the OS packages. Called with a
# reboot argument (the @reboot cron entry) it waits 10 seconds for the network first. A manual run passes no
# argument and does neither.
#
# Robustness:
# - systemd automatically restarts the RpiCore process on exit (if auto-start is enabled).
# - systemd automatically restarts the RpiCore process if it stops sending regular pings to systemd (if
#   auto-start is enabled).
# - RpiCore regularly checks internet connectivity and takes recovery actions, and eventually triggers a
#   reboot to attempt to recover.
# - We use systemd's NRestarts counter to generate diagnostics after an abormal failure (Python exception,
#   stopped sending watchdog to systemd, process killed, etc). DeviceHealth checks the NRestarts value on
#   startup. And we reset the value here and in BCLI when stopping the service or during a normal restart.
##############################################################################################################

##############################################################################################################
# Mirror all output to syslog as well as stdout.
#
# `tee` duplicates the combined stdout/stderr to the original stream (terminal or caller) and to `logger`,
# which writes to syslog under the EXPIDITE tag. We skip the redirect when `logger` is unavailable (e.g. on a
# dev workstation).
##############################################################################################################
if command -v logger >/dev/null 2>&1; then
    exec > >(tee >(/usr/bin/logger -t EXPIDITE)) 2>&1
fi

os_update="no"
boot_run="no"
if [ "$1" == "os_update" ]; then
    os_update="yes"
elif [ "$1" == "reboot" ]; then
    boot_run="yes"
fi

SERVICE_USER="bee-ops"

##############################################################################################################
# Output helpers.
##############################################################################################################
# Echo a header for clear separation of the rpi_installer output.
echo_header() {
    printf '#%.0s' {1..120}
    echo
    echo "# $1"
    printf '#%.0s' {1..120}
    echo
}

# Run one step of the installer: print a header, then call the step's function. The header is the title, if
# one is given, otherwise the function's name.
run_step() {
    echo_header "${2:-$1}"
    "$1"
}

# Report an error and stop the installer.
stop() {
    echo "$*" >&2
    exit 1
}

# Report a problem that the installer carries on past.
warn() {
    echo "Warning: $*" >&2
}

##############################################################################################################
# Refuse to run as root / under sudo.
#
# This script must run as the unprivileged service user ($SERVICE_USER); it escalates with `sudo` internally
# only for the specific steps that need it. Running the whole script as root (e.g. `sudo rpi_installer.sh`)
# breaks the install because $HOME resolves to /root: the venv, ~/.expidite config, SSH keys, crontab and the
# systemd User= settings all end up associated with the wrong user.
##############################################################################################################
exit_if_run_as_root() {
    if [ "$(id -u)" -eq 0 ]; then
        echo "ERROR: rpi_installer.sh must NOT be run as root or with sudo." >&2
        echo "It runs as the '$SERVICE_USER' user and uses sudo internally only where required." >&2
        echo "Re-run it without sudo, for example:" >&2
        echo "    ./rpi_installer.sh" >&2
        echo "or, from a root shell, run it as the service user:" >&2
        echo "    sudo -u $SERVICE_USER ./rpi_installer.sh" >&2
        exit 1
    fi
}

##############################################################################################################
# Ensure passwordless sudo is configured (Raspberry Pi Imager does not do this automatically).
##############################################################################################################
ensure_passwordless_sudo() {
    if ! sudo -n true 2>/dev/null; then
        echo "Passwordless sudo not configured. Setting up sudoers configuration..."
        # This requires entering the password once to set up passwordless sudo.
        echo "$SERVICE_USER ALL=(ALL) NOPASSWD: ALL" | sudo tee /etc/sudoers.d/010_pi-nopasswd > /dev/null
        sudo chmod 440 /etc/sudoers.d/010_pi-nopasswd
        echo "Passwordless sudo configured successfully."
    else
        echo "Passwordless sudo already configured."
    fi
}

##############################################################################################################
# Prevent the Expidite RpiCore process from running while rpi_installer runs.
##############################################################################################################
stop_expidite_service() {
  # Stop the service if it is currently running.
  # `systemctl stop` sends SIGTERM, which RpiCore turns into a graceful shutdown (flushing journals and
  # spilling unsent uploads to the disk spool), and blocks until every process in the service cgroup has
  # exited; systemd escalates to SIGKILL itself after TimeoutStopSec. So the installer never proceeds
  # while RpiCore is still running. SIGKILL here is only the fallback if the stop fails outright; it is
  # followed by another blocking stop because `systemctl kill` returns without waiting for process exit.
  if systemctl is-active --quiet expidite.service; then
      echo "Stopping expidite.service gracefully (may take a few minutes to flush data)..."
      if ! sudo systemctl stop expidite.service; then
          warn "failed to stop expidite.service; killing it"
          sudo systemctl kill --signal=SIGKILL --kill-whom=all expidite.service || warn "failed to kill expidite.service"
          sudo systemctl stop expidite.service || warn "failed to stop expidite.service after kill"
      fi
  fi
  # Reset the restart counter so the upgrade isn't mistaken for an abnormal restart.
  sudo systemctl reset-failed expidite.service 2>/dev/null || true
}

##############################################################################################################
# OS updates occur on a cron job which could lead to all devices being updated at the same time. To avoid
# overloading the network, we stagger updates by a random amount between 0 and 20 minutes.
#
# This must run before stop_expidite_service so that RpiCore keeps collecting data while we sleep, and after
# export_system_cfg, which sets venv_dir.
#
# A new install does not sleep: someone is usually waiting for it. A new install is one with no venv yet, the
# same test create_and_activate_venv uses to set new_install, which it does only after this has run. That
# covers a new install run with the os_update argument; one run without it has os_update="no" here anyway.
##############################################################################################################
stagger_os_update() {
    if [ -z "$venv_dir" ] || [ ! -d "$HOME/$venv_dir" ]; then
        echo "New install; not staggering."
    elif [ "$os_update" == "yes" ]; then
        sleep_time=$((RANDOM % 1200))
        echo "Sleeping for $sleep_time seconds to stagger updates."
        sleep $sleep_time
    fi
}

##############################################################################################################
# On the @reboot cron run only, sleep for 10 seconds to give the network time to come up before the git and
# pip steps. expidite.service is ordered After=network-online.target, but that ordering does not cover this
# script: cron starts it without waiting for the network, and with no network the expidite and user code
# installs fail and are not retried until the next run. 10 seconds makes a working network more likely but
# does not guarantee it. Manual, IoT Hub and weekly runs happen long after boot, so they skip the wait.
#
# This runs before stop_expidite_service so that RpiCore keeps collecting data while we sleep.
##############################################################################################################
wait_after_boot() {
    if [ "$boot_run" == "yes" ]; then
        sleep 10
    else
        echo "Not a boot run; no wait needed."
    fi
}

##############################################################################################################
# Check pre-requisites.
##############################################################################################################
check_prerequisites() {
    [ -d "$HOME/.expidite" ] || stop "Error: $HOME/.expidite directory is missing"
    [ -f "$HOME/.expidite/system.cfg" ] || stop "Error: system.cfg file is missing in $HOME/.expidite"
    [ -f "$HOME/.expidite/keys.env" ] || stop "Error: keys.env file is missing in $HOME/.expidite"
    command -v sudo >/dev/null 2>&1 || stop "Error: sudo is not installed or not available"

    # Check ssh is enabled
    if ! systemctl is-active --quiet ssh; then
        echo "Error: SSH is not enabled. Please enable SSH."
        # This is not a fatal error, but we need to warn the user
    fi
    # Check the OS is 64-bit. A Pi Zero may run either a 32-bit or a 64-bit OS image.
    if [ "$(getconf LONG_BIT)" == "64" ] || [ "$(uname -m)" == "aarch64" ]; then
        echo "64-bit OS detected"
    elif is_pi_zero; then
        echo "32-bit OS detected (armv7/armhf)."
        echo "Proceeding with install for Pi Zero profile."
    else
        echo "!!! 32-bit OS detected !!!"
        echo "RpiCore is not supported on 32-bit OS because key packages like Ultralytics require 64-bit."
        stop "Please install a 64-bit OS and re-run this script."
    fi
    echo "All pre-requisites are met."

    # Ensure the flags directory exists
    mkdir -p "$HOME/.expidite/flags"

    # Check for repeated reboot failures to prevent cyclical reboots
    REBOOT_COUNT_FILE="$HOME/.expidite/flags/reboot_count"
    REBOOT_TIMESTAMP_FILE="$HOME/.expidite/flags/last_reboot_time"
    current_time=$(date +%s)

    if [ -f "$REBOOT_COUNT_FILE" ]; then
        reboot_count=$(<"$REBOOT_COUNT_FILE")
        last_reboot_time=$(cat "$REBOOT_TIMESTAMP_FILE" 2>/dev/null || echo "0")
        time_since_reboot=$((current_time - last_reboot_time))

        # If we've rebooted more than 3 times in the last hour, stop rebooting
        if [ "$reboot_count" -gt 3 ] && [ "$time_since_reboot" -lt 3600 ]; then
            echo "WARNING: Too many reboots detected ($reboot_count in last hour). Disabling automatic reboots."
            rm -f "$HOME/.expidite/flags/reboot_required"
            echo "REBOOT_DISABLED" > "$HOME/.expidite/flags/reboot_disabled"
            # This flag is the last line of defence against a reboot loop, and the loop it stops is exactly
            # what denies it a clean shutdown to flush on. Losing it means the loop simply resumes.
            sync
            return
        elif [ "$time_since_reboot" -gt 3600 ]; then
            # Reset counter after 1 hour
            echo "0" > "$REBOOT_COUNT_FILE"
        fi
    else
        echo "0" > "$REBOOT_COUNT_FILE"
    fi

    # Delete the reboot_required flag if it exists (normal startup)
    if [ -f "$HOME/.expidite/flags/reboot_required" ]; then
        rm "$HOME/.expidite/flags/reboot_required"
    fi
}

##############################################################################################################
# Device detection, for the few steps that differ on a Raspberry Pi Zero or on a device with little RAM.
##############################################################################################################
# A Pi Zero's model, such as "Raspberry Pi Zero 2 W Rev 1.0", contains "Zero".
is_pi_zero() { grep -qa "Zero" /proc/device-tree/model 2>/dev/null; }

# Returns total memory in MB as an integer.
get_total_mem_mb() {
    awk '/MemTotal/ { print int($2/1024) }' /proc/meminfo
}

##############################################################################################################
# Get the pip package name for a package installed from a git repository URL. The pip package name (from
# pyproject.toml) may differ from the git repo name. Falls back to the repo name extracted from the URL if no
# match is found.
##############################################################################################################
get_pip_package_name() {
    local repo_name
    repo_name=$(basename "$1" .git)
    if pip show "$repo_name" >/dev/null 2>&1; then
        echo "$repo_name"
        return
    fi
    local resolved
    resolved=$(python3 -c "
import importlib.metadata, re, sys
repo = sys.argv[1].lower()
repo_stripped = re.sub(r'[-_.]', '', repo)
for dist in importlib.metadata.distributions():
    try:
        du = dist.read_text('direct_url.json')
        if du and repo in du.lower():
            print(dist.metadata['Name'])
            sys.exit(0)
    except Exception:
        pass
for dist in importlib.metadata.distributions():
    name = re.sub(r'[-_.]', '', dist.metadata['Name'].lower())
    if name == repo_stripped:
        print(dist.metadata['Name'])
        sys.exit(0)
sys.exit(1)
" "$repo_name" 2>/dev/null)
    echo "${resolved:-$repo_name}"
}

##############################################################################################################
# Run `pip install` and flush the result to disk before continuing.
#
# ext4 allocates blocks for newly written files lazily: the directory entry and inode are journaled promptly,
# but the file *contents* may not reach the SD card for up to ~30s after pip returns. An unclean shutdown in
# that window - a power blip, a brownout, a watchdog reset - leaves the package tree fully present with every
# file truncated to zero bytes. That state is uniquely nasty because a zero-byte .py file is a *valid empty
# module*: the import succeeds, and the failure only surfaces later as an ImportError naming a file that looks
# perfectly fine on disk.
#
# We sync on the failure path too, though it repairs nothing. Most pip failures (network, resolution, build)
# abort before site-packages is touched, so there are no dirty pages and the sync is a cheap no-op. But when
# pip fails *during* the install it first rolls back, restoring the previous working version from its temp
# backup - and that rollback is itself just dirty pages. The sync is what makes the restored-good state
# survive a power cut, instead of the half-written new version being what gets recovered.
#
# Note the bound: this only closes the window between pip returning and the installer continuing. A power cut
# *inside* pip's own writes still produces the zero-byte tree; detecting and self-healing that is the job of
# the post-install verification, not of this function.
#
# The exit status is preserved, so `||` fallbacks and `if pip_install ...; then` call sites behave exactly as
# they did with a bare `pip install`.
#
# --no-cache-dir because pip never prunes ~/.cache/pip, which stores every old version.
##############################################################################################################
pip_install() {
    local rc=0
    pip install --no-cache-dir "$@" || rc=$?
    sync
    return $rc
}

##############################################################################################################
# Flag that a reboot is required, and make the flag durable before continuing.
#
# `touch` alone leaves the flag as a dirty inode that may not reach the SD card for ~30s - the same ext4
# behaviour pip_install works around. Every caller here is followed by minutes of further install work, so
# that window is wide open, and a power cut inside it loses the flag entirely: the device comes back up
# having silently skipped a reboot it needed. After an OS package upgrade that leaves rpicam broken until
# some later run happens to reboot; after a repair it leaves the running services holding module files that
# were deleted from underneath them.
##############################################################################################################
flag_reboot_required() {
    touch "$HOME/.expidite/flags/reboot_required"
    sync
}

##############################################################################################################
# Repair an install that failed verification on a previous run.
#
# Without this the bad state is permanent, which is what turned one bad install into four dead devices:
# install_expidite skips the install whenever the remote hash matches the cached one, and that cache was
# written *before* the damage occurred. So every subsequent boot concludes expidite is already up to date and
# leaves the broken package exactly where it is. Nothing short of a human with an SSH session recovers it.
#
# Three things are needed to make the reinstall actually stick:
#
# - Clear both hash caches, so install_expidite and install_user_code stop short-circuiting. We clear the
#   user's too: whatever zeroed expidite was equally able to zero the user's package, which is installed in
#   the same run and so was being written in the same window.
#
# - Purge the damaged tree. pip works out what to uninstall from the dist-info RECORD, and on a zeroed
#   install RECORD is itself zero bytes - pip cannot remove what it cannot enumerate. We purge only expidite,
#   whose on-disk layout we know; the user's package is left to --force-reinstall because its import name is
#   not reliably derivable from its pip name.
#
# - Bypass pip's caches. ~/.cache/pip is on the same SD card and was being written in the same window, so a
#   cached wheel may itself be truncated; installing from it would faithfully reproduce the damage.
#
# --force-reinstall also reinstalls dependencies, which on a Pi means re-fetching numpy/pandas/opencv and can
# take many minutes. That is the right trade for a path that only runs on a device already known to be
# broken: thoroughness matters more than speed, and a zeroing power cut could equally have hit a dependency.
#
# Called once the remote hash is in hand, deliberately: that hash is proof we can reach GitHub. Purging the
# local copy first and only then discovering there is no network would leave the device with no package at
# all, which is worse than the broken one it started with.
##############################################################################################################
PIP_HEAL_ARGS=()

# Set by heal_broken_install so install_expidite knows this run is a repair rather than a routine upgrade,
# and can flag the reboot that a repair needs but a same-version reinstall would otherwise not trigger.
EXPIDITE_HEAL_ACTIVE="no"

# Is the installed expidite actually usable? Shared by heal_broken_install (as a precondition, before we
# decide whether to reinstall) and verify_expidite_install (as a postcondition, after we have). The output -
# a success line or a traceback - is left in EXPIDITE_IMPORT_RESULT for the caller to log.
#
# See verify_expidite_install for why these two imports, and why this is a semantic check rather than a scan
# for zero-byte files.
EXPIDITE_IMPORT_RESULT=""

expidite_imports_ok() {
    local rc=0
    EXPIDITE_IMPORT_RESULT=$("$HOME/$venv_dir/bin/python" -c "
from expidite_rpi import RpiCore
import expidite_rpi.management.management_service
print('RpiCore and the management service module both import cleanly')
" 2>&1) || rc=$?
    return $rc
}

# Where this venv installs packages. Empty if the venv's python cannot be run.
expidite_site_packages() {
    "$HOME/$venv_dir/bin/python" -c "import sysconfig; print(sysconfig.get_paths()['purelib'])" 2>/dev/null
}

# Is expidite present on disk at all? This separates damage - present but unusable, which is what
# heal_broken_install repairs - from mere absence, which is just an install that has not happened yet.
#
# A zeroed tree answers yes, which is the case that matters: `pip show` still reports a version and the
# package directory is still there, and that is exactly what makes that failure mode so hard to spot. We
# fall back to looking for the package directory because a zeroed dist-info can defeat `pip show` while
# leaving behind a tree that still needs purging.
expidite_is_installed() {
    "$HOME/$venv_dir/bin/python" -m pip show expidite >/dev/null 2>&1 && return 0
    local site_packages
    site_packages=$(expidite_site_packages)
    [ -n "$site_packages" ] && [ -d "$site_packages/expidite_rpi" ]
}

heal_broken_install() {
    local reason
    if [ -f "$HOME/.expidite/flags/install_verification_failed" ]; then
        reason="the previous run failed verification"
    elif ! expidite_is_installed; then
        # Absence is not damage. On a first install - or on any run whose venv exists but was never
        # populated - there is nothing to purge and nothing to force pip past, and install_expidite already
        # clears the hash cache when `pip show` comes up empty, so the normal install path handles it.
        #
        # Without this branch the import check below fails with ModuleNotFoundError on every fresh
        # provision, and the run "repairs" a package that was never there: --force-reinstall --no-cache-dir
        # applied to both installs, re-fetching every pinned dependency with no cache to fall back on, plus
        # a reboot flagged as if a repair had happened, plus a log that reads like a damaged device.
        echo "Expidite is not installed yet; nothing to repair (normal for a first install)."
        return 0
    elif ! expidite_imports_ok; then
        # Checking the live state, not just the flag, is what makes the repair happen in *this* run.
        #
        # The flag alone is written at the end of a run and read at the start of the next one, so a repair
        # driven only by the flag is always deferred by a run - and verify_expidite_install suppresses the
        # reboot that would have produced that next run. The two guards deadlock: one waits for a next run,
        # the other removes the thing that triggers one, and the device sits broken until the weekly cron.
        reason="the installed package does not import"
    else
        return 0
    fi

    echo_header "Repairing expidite install ($reason)"
    cat "$HOME/.expidite/flags/install_verification_failed" 2>/dev/null
    [ -n "$EXPIDITE_IMPORT_RESULT" ] && echo "$EXPIDITE_IMPORT_RESULT"

    # Applied to every install in this run, so the repair is not defeated by pip deciding the already-present
    # (but broken) distribution satisfies the requirement.
    PIP_HEAL_ARGS=(--force-reinstall --no-cache-dir)
    EXPIDITE_HEAL_ACTIVE="yes"

    rm -f "$HOME/.expidite/flags/expidite-repo-last-hash" "$HOME/.expidite/flags/user-repo-last-hash"

    if [ -z "$EXP_REMOTE_HASH" ]; then
        echo "No remote hash (GitHub unreachable); skipping the purge and leaving the current files in place."
        echo "The cleared hash caches mean the install will be retried as soon as the network returns."
        sync
        return 0
    fi

    local site_packages
    site_packages=$(expidite_site_packages)
    if [ -n "$site_packages" ] && [ -d "$site_packages/expidite_rpi" ]; then
        echo "Purging damaged expidite package from $site_packages"
        rm -rf "$site_packages/expidite_rpi" "$site_packages"/expidite-*.dist-info
    else
        echo "Could not locate the installed expidite package; relying on --force-reinstall alone."
    fi
    sync
}

##############################################################################################################
# Read system.cfg file and export the key-value pairs found.
##############################################################################################################
# The system.cfg settings this script reads. Declared (but not set) so that shellcheck knows where they come
# from.
declare venv_dir expidite_git_branch my_git_repo_url my_git_branch my_git_ssh_private_key_file \
    my_package_name my_start_script auto_start auto_start_management_service manage_leds enable_firewall \
    enable_volatile_logs enable_i2c enable_bluetooth

trim_whitespace() {
    local s=$1
    s="${s#"${s%%[![:space:]]*}"}"
    s="${s%"${s##*[![:space:]]}"}"
    printf '%s' "$s"
}

export_system_cfg() {
    [ -f "$HOME/.expidite/system.cfg" ] || stop "Error: system.cfg file is missing in $HOME/.expidite"
    dos2unix -q "$HOME/.expidite/system.cfg" || stop "Failed to convert system.cfg to Unix format"
    local key value
    # The || reads a last line that has no newline after it.
    while IFS='=' read -r key value || [ -n "$key" ]; do
        # Not xargs, which fails on an apostrophe, as in a comment like "# Show the device's status".
        key=$(trim_whitespace "$key")
        value=$(trim_whitespace "$value")
        if [[ $key != \#* && $key != "" ]]; then
            if [[ $key =~ ^[a-zA-Z_][a-zA-Z0-9_]*$ ]]; then
                # Strip one pair of surrounding double or single quotes from the value.
                if [[ $value =~ ^\"(.*)\"$ || $value =~ ^\'(.*)\'$ ]]; then
                    value=${BASH_REMATCH[1]}
                fi
                export "$key"="$value"
            else
                warn "Skipping invalid key '$key' in system.cfg"
            fi
        fi
    done < "$HOME/.expidite/system.cfg"

    # If expidite_git_branch is not set, default to main
    if [ -z "$expidite_git_branch" ]; then
        expidite_git_branch="main"
    fi
}

##############################################################################################################
# Show on the LEDs that the installer is running (fast red blink) and then that it has finished (red on), if
# system.cfg sets manage_leds="Yes". led_control.py (led-manager.service) shows what is written to
# $TMP_FLAGS_DIR/LED_STATUS.
##############################################################################################################
TMP_FLAGS_DIR="/expidite/tmp/tmp_flags"
set_leds_start() {
    if [ "$manage_leds" == "Yes" ]; then
        mkdir -p "$TMP_FLAGS_DIR" || warn "Failed to create flags directory"
        echo "red:blink:0.25" > "$TMP_FLAGS_DIR/LED_STATUS" || warn "Failed to set LED status"
    fi
}

set_leds_end() {
    if [ "$manage_leds" == "Yes" ]; then
        echo "red:on" > "$TMP_FLAGS_DIR/LED_STATUS" || warn "Failed to set LED status"
    fi
}

##############################################################################################################
# Install SSH keys from the ./expidite directory to the ~/.ssh directory.
##############################################################################################################
install_ssh_keys() {
    # Skip if the SSH keys already exist
    if [ -f "$HOME/.ssh/$my_git_ssh_private_key_file" ]; then
        echo "SSH keys already installed."
        return
    fi

    # Otherwise, create the ~/.ssh directory if it doesn't exist
    if [ ! -d "$HOME/.ssh" ]; then
        mkdir -p "$HOME/.ssh" || stop "Failed to create ~/.ssh directory"
        chmod 700 "$HOME/.ssh" || stop "Failed to set permissions for ~/.ssh directory"
    fi

    # Only install keys if $my_git_ssh_private_key_file is set in the system.cfg file
    if [ -z "$my_git_ssh_private_key_file" ]; then
        echo "my_git_ssh_private_key_file is not set in system.cfg"
    else
        # Copy the users private key file to the ~/.ssh directory
        if [ -f "$HOME/.expidite/$my_git_ssh_private_key_file" ]; then
            cp "$HOME/.expidite/$my_git_ssh_private_key_file" "$HOME/.ssh/" \
                || stop "Failed to copy $my_git_ssh_private_key_file to ~/.ssh"
            chmod 600 "$HOME/.ssh/$my_git_ssh_private_key_file" \
                || stop "Failed to set permissions for $my_git_ssh_private_key_file"
        else
            echo "Error: Private key file $my_git_ssh_private_key_file does not exist in $HOME/.expidite"
            # This is not a fatal error (it may be intentional if a public repo), but we need to warn the user
        fi

        # Set up known_hosts for GitHub if it doesn't already exist
        if ! ssh-keygen -F github.com > /dev/null; then
            ssh-keyscan github.com >> "$HOME/.ssh/known_hosts"
        fi

        echo "SSH keys installed successfully."
    fi
}

##############################################################################################################
# Create a virtual environment if it doesn't already exist.
# The venv location is specified in the system.cfg (venv_dir).
##############################################################################################################
create_and_activate_venv() {
    [ -n "$venv_dir" ] || stop "Error: venv_dir is not set in system.cfg"

    # Check if the venv directory already exists
    if [ -d "$HOME/$venv_dir" ]; then
        echo "Virtual environment already exists at $HOME/$venv_dir"
        export new_install="no"
    else
        # Create the virtual environment
        echo "Creating virtual environment at $venv_dir..."
        python -m venv "$HOME/$venv_dir" --system-site-packages || stop "Failed to create virtual environment"
        echo "Virtual environment created successfully."

        # Export a variable to indicate that this was a new install and that an os update is required
        export new_install="yes"
        export os_update="yes"
    fi

    # Ensure the virtual environment exists before activating
    [ -f "$HOME/$venv_dir/bin/activate" ] || stop "Error: Virtual environment activation script not found"

    # pip never prunes ~/.cache/pip. Installs here pass --no-cache-dir, but the pip that installs build tools
    # such as setuptools when a package is built from source doesn't inherit it, and pip run by hand uses the
    # cache too. Keep the cache for those build tools, which rarely change, but delete every file in it more
    # than 30 days old. This leaves empty folders behind, which take up negligible space.
    find "$HOME/.cache/pip" -type f -mtime +30 -delete 2>/dev/null

    echo "Activating virtual environment..."
    # shellcheck source=/dev/null
    source "$HOME/$venv_dir/bin/activate" || stop "Failed to activate virtual environment"
}

##############################################################################################################
# Install OS packages using apt-get
# We use this rather than conda or uv because we want packages that are optimised for RPi and we want to use
# the system package manager to install them.
##############################################################################################################
install_os_packages() {
    apt_dpkg_opts=(
        -o Dpkg::Options::="--force-confdef"
        -o Dpkg::Options::="--force-confold"
    )
    { sudo apt-get update && sudo apt-get "${apt_dpkg_opts[@]}" upgrade -y; } \
        || warn "Failed to update package list"
    if is_pi_zero; then
        # A Pi Zero has its own package list, which has no rpi-connect-lite.
        base_packages=(
            pip
            git
            libsystemd-dev
            ffmpeg
            python3-smbus
        )
        science_packages=(
            python3-scipy
            python3-pandas
            libopenblas0-pthread
            libopenblas-dev
            build-essential
            gfortran
            pkg-config
            python3-dev
        )
        sudo apt-get "${apt_dpkg_opts[@]}" install -y "${base_packages[@]}" \
            || warn "Failed to install base packages"

        echo "Installing science stack for pandas/scipy/opencv."
        sudo apt-get install -y "${science_packages[@]}" || warn "Failed to install science stack"
    else
        sudo apt-get \
            "${apt_dpkg_opts[@]}" \
            install -y \
            pip git libsystemd-dev ffmpeg libcamera-dev python3-picamera2 \
            python3-smbus || warn "Failed to install sensor packages"
    fi
    # If we install the lite version (no desktop), we need to install the full version of rpicam-apps
    # Otherwise we get ERROR: *** Unable to find an appropriate H.264 codec ***
    sudo apt-get purge -y rpicam-apps-lite || warn "Failed to remove rpicam-apps-lite"
    if is_pi_zero; then
        camera_python_packages=(
            libcamera-dev
            python3-picamera2
            rpicam-apps
        )
        sudo apt-get install -y "${camera_python_packages[@]}" \
            || warn "Failed to install camera packages"
    else
        sudo apt-get install -y rpi-connect-lite rpicam-apps \
            || warn "Failed to install rpi connect and rpicam-apps"
    fi
    sudo apt-get autoremove -y || warn "Failed to remove unnecessary packages"
    # apt-get keeps every download; so cleanup old versions.
    sudo apt-get clean || warn "Failed to clean apt cache"
    echo "OS packages installed successfully."
    # A reboot is always required after installing packages, otherwise the system is unstable
    # (eg rpicam broken pipe)
    flag_reboot_required
}

##############################################################################################################
# Install the Uncomplicated Firewall and set appropriate rules.
##############################################################################################################
install_ufw() {
    # If enable_firewall="Yes"
    if [ "$enable_firewall" != "Yes" ]; then
        echo "Firewall installation skipped as enable_firewall is not set to 'Yes'."
        return
    fi
    sudo apt-get install -y ufw

    # ufw already lets in replies to outbound traffic (so IoT Hub, blob storage, DNS, NTP and apt need no
    # rule), DHCP replies, mDNS and loopback (which the on-demand SSH tunnel uses to reach sshd). Inbound
    # rules are only needed for servers the device runs, plus IGMP so multicast group membership (and so
    # mDNS) survives IGMP-snooping switches.
    sudo ufw default deny incoming
    sudo ufw default allow outgoing
    # No reset: that would also wipe rules added outside this installer, such as bee_ops' Ray cluster rule.
    sudo ufw allow proto igmp from any to 224.0.0.1
    sudo ufw allow proto igmp from any to 224.0.0.251
    sudo ufw allow 22
    # Delete rules earlier installers added for servers the device doesn't run.
    local rule
    for rule in "allow 53" "allow 67/udp" "allow 68/udp" "allow 443" "allow 5000"; do
        if sudo ufw show added | grep -qxF "ufw $rule"; then
            # shellcheck disable=SC2086 # The rule is meant to split into ufw arguments.
            sudo ufw delete $rule
        fi
    done
    if ! sudo ufw status | grep -qx "Status: active"; then
        sudo ufw --force enable
    fi
}

##############################################################################################################
# Install expidite's RpiCore
##############################################################################################################
install_expidite() {
    EXP_HASH_FILE="$HOME/.expidite/flags/expidite-repo-last-hash"
    current_version=$(pip show expidite | grep Version)
    echo "Current version: $current_version"

    # If the current version is blank, remove any existing EXP_HASH_FILE which might be left over
    # from a previous installation
    if [ -z "$current_version" ]; then
        rm -f "$EXP_HASH_FILE"
    fi

    # shellcheck source=/dev/null
    source "$HOME/$venv_dir/bin/activate" || stop "Failed to activate virtual environment"

    # If git doesn't exist, then the previous OS update failed part way through; re-run it.
    if ! command -v git >/dev/null 2>&1; then
        echo "Git is not installed. Re-running OS package installation."
        run_step install_os_packages "Install OS packages"
    fi

    ##########################################################################################################
    # We don't return exit code 1 if the install fails, because we want to continue with the rest of the
    # script and this can happen due to transient network issues causing github.com name resolution to fail.
    ##########################################################################################################
    # Check if the branch exists
    if ! git ls-remote --heads https://github.com/oxford-bee-ops/expidite.git "$expidite_git_branch" > /dev/null; then
        warn "Branch '$expidite_git_branch' does not exist in the repository."
    fi

    # 1. Get remote HEAD commit hash (using HTTPS since expidite is a public repository)
    EXP_REMOTE_HASH=$(git ls-remote "https://github.com/oxford-bee-ops/expidite.git" "refs/heads/$expidite_git_branch" | awk '{print $1}')

    # 1a. Repair a previously-failed install before the hash comparison below can short-circuit it. Placed
    # after the ls-remote so the purge only happens once we know GitHub is reachable.
    heal_broken_install

    # 2. Load last-installed hash (if any)
    if [[ -f "$EXP_HASH_FILE" ]]; then
        EXP_LOCAL_HASH=$(<"$EXP_HASH_FILE")
    else
        EXP_LOCAL_HASH=""
    fi

    # 3. Compare and install only if changed (or if [ "$new_install" == "yes" ])
    if [[ "$EXP_REMOTE_HASH" != "$EXP_LOCAL_HASH" || "$new_install" == "yes" ]]; then
        echo "Detected new commit $EXP_REMOTE_HASH on branch $expidite_git_branch."
        exp_install_success="false"
        if pip_install "${PIP_HEAL_ARGS[@]}" \
                "git+https://github.com/oxford-bee-ops/expidite.git@$expidite_git_branch"; then
            exp_install_success="true"
        else
            echo "Failed to install Expidite"
        fi

        updated_version=$(pip show expidite | grep Version)

        # Only cache the hash if the install actually succeeded. The hash file is what makes every later run
        # skip this block ("No changes detected"), so writing it after a failed install tells all future runs
        # that a version we never installed is present - the failure is not merely swallowed, it is recorded
        # as a success and can never be retried. install_user_code_from_git_clone already guards its hash
        # write this way; this one did not, and that is why four devices stayed broken across every reboot.
        if [ "$exp_install_success" == "true" ]; then
            echo "Expidite installed successfully. Now version: $updated_version"

            # We store the updated_version in the flags directory for later use in logging
            echo "$updated_version" > "$HOME/.expidite/expidite_code_version"
            echo "$EXP_REMOTE_HASH" > "$EXP_HASH_FILE"
            sync

            # If the version has changed, we need to set a flag so we reboot at the end of the script
            if [ "$current_version" != "$updated_version" ]; then
                echo "Expidite version has changed from $current_version to $updated_version. Reboot required."
                # Set a flag to indicate that a reboot is required
                flag_reboot_required
            elif [ "$EXPIDITE_HEAL_ACTIVE" == "yes" ]; then
                # A repair reinstalls the *same* version, so the check above never fires - yet a repair needs
                # the reboot more than a version bump does. heal_broken_install deleted and recreated
                # site-packages/expidite_rpi underneath a running system: expidite-management.service is not
                # stopped by this script and has been importing from that directory, so it is now holding
                # module objects whose files were removed. Only a reboot gets every process onto the new
                # files.
                #
                # This cannot loop. The reboot is flagged only after a *successful* reinstall, and a
                # successful reinstall means the next run's precondition check passes, so it does not heal
                # and does not flag another reboot. Exactly one reboot, with the cyclical-reboot guard still
                # underneath it as a backstop.
                echo "Expidite was repaired at the same version ($updated_version). Reboot required."
                flag_reboot_required
            fi
        else
            echo "Install failed; hash NOT updated, so this install will be retried on the next run."
            echo "Current version remains: $updated_version"
            # Deliberately no reboot flag: rebooting cannot fix a failed download, and doing so on every run
            # is exactly the cyclical reboot we are trying to prevent.
        fi
    else
        echo "No changes detected on branch $expidite_git_branch. Skipping install."
    fi

    # Make sure the rpi_installer.sh script is executable
    # Check the script is in the venv directory
    [ -f "$HOME/$venv_dir/scripts/rpi_installer.sh" ] \
        || stop "Error: rpi_installer.sh not found in $HOME/$venv_dir/scripts/"
    # Ensure the scripts are executable
    if [ -d "$HOME/$venv_dir/scripts" ]; then
        chmod +x "$HOME/$venv_dir/scripts"/*.sh || stop "Failed to make $HOME/$venv_dir/scripts/*.sh executable"
        chmod +x "$HOME/$venv_dir/scripts"/*.py || stop "Failed to make $HOME/$venv_dir/scripts/*.py executable"
        echo "Scripts made executable."
    else
        echo "Error: $HOME/$venv_dir/scripts/ directory not found"
    fi
}

##############################################################################################################
# Determine if we're using SSH or HTTPS and format URLs accordingly.
##############################################################################################################
fix_my_git_repo() {
    local git_repo_url="$1"
    local use_ssh="$2"

    if [ "$use_ssh" == "true" ]; then
        # Convert to SSH format for pip: git@github.com:owner/repo.git
        if [[ $git_repo_url == *"github.com/"* ]] && [[ $git_repo_url != *"git@"* ]]; then
            # Convert "github.com/owner/repo.git" to "git@github.com:owner/repo.git"
            git_repo_url="${git_repo_url/github.com\//github.com:}"
            git_repo_url="git@$git_repo_url"
        elif [[ $git_repo_url == *"github.com:"* ]] && [[ $git_repo_url != *"git@"* ]]; then
            # Convert "github.com:owner/repo.git" to "git@github.com:owner/repo.git"
            git_repo_url="git@$git_repo_url"
        elif [[ $git_repo_url == *"https://github.com/"* ]]; then
            # Convert "https://github.com/owner/repo.git" to "git@github.com:owner/repo.git"
            git_repo_url="${git_repo_url/https:\/\/github.com\//git@github.com:}"
        elif [[ $git_repo_url != *"git@"* ]]; then
            # Fallback: assume it needs git@ prefix and colon format
            git_repo_url="git@$git_repo_url"
            # Convert any remaining forward slashes after github.com to colon
            git_repo_url="${git_repo_url/github.com\//github.com:}"
        fi
    else
        # Convert to HTTPS format for public repos: https://github.com/owner/repo.git
        if [[ $git_repo_url == *"git@github.com:"* ]]; then
            # Convert "git@github.com:owner/repo.git" to "https://github.com/owner/repo.git"
            git_repo_url="${git_repo_url/git@github.com:/https://github.com/}"
        elif [[ $git_repo_url == *"git@github.com/"* ]]; then
            # Convert "git@github.com/owner/repo.git" to "https://github.com/owner/repo.git"
            git_repo_url="${git_repo_url/git@github.com\//https://github.com/}"
        elif [[ $git_repo_url == *"github.com:"* ]] && [[ $git_repo_url != *"git@"* ]]; then
            # Convert "github.com:owner/repo.git" to "https://github.com/owner/repo.git"
            git_repo_url="${git_repo_url/github.com:/https://github.com/}"
        elif [[ $git_repo_url != *"https://"* ]] && [[ $git_repo_url != *"http://"* ]]; then
            # Add https:// prefix if missing
            git_repo_url="https://$git_repo_url"
        fi
    fi
    echo "$git_repo_url"
}

##############################################################################################################
# When expidite_git_branch is not main, reinstall expidite from that branch after user-code installation
# in case pip resolved the user-code's expidite dependency back to main.
##############################################################################################################
_saved_expidite_version=""

save_expidite_version() {
    _saved_expidite_version=$(pip show expidite 2>/dev/null | awk '/^Version:/{print $2}')
}

restore_expidite_if_overridden() {
    if [ "$expidite_git_branch" != "main" ]; then
        local exp_ver
        exp_ver=$(pip show expidite 2>/dev/null | awk '/^Version:/{print $2}')
        if [ -n "$_saved_expidite_version" ] && [ "$exp_ver" != "$_saved_expidite_version" ]; then
            echo "Expidite was changed ($_saved_expidite_version -> $exp_ver) by user-code install."
            echo "Restoring expidite from branch $expidite_git_branch..."
            pip_install "git+https://github.com/oxford-bee-ops/expidite.git@$expidite_git_branch" \
                || warn "Failed to restore expidite from branch $expidite_git_branch"
        fi
    fi
}

install_user_code() {
    if [ -z "$my_package_name" ]; then
        install_user_code_from_git_clone
    else
        install_user_code_from_package
    fi
}

##############################################################################################################
# Install user's code from a Python wheel in a GitHub release in a GitHub private repository.
##############################################################################################################
install_user_code_from_package() {
    project_name=$(get_pip_package_name "$my_git_repo_url")
    current_version=$(pip show "$project_name" 2>/dev/null | grep Version)

    save_expidite_version
    # github_installer.py pips the wheel in-process, so it needs the same flush that pip_install performs.
    "$HOME/$venv_dir/scripts/github_installer.py"
    sync
    restore_expidite_if_overridden

    updated_version=$(pip show "$project_name" 2>/dev/null | grep Version)

    if [[ "$current_version" != "$updated_version" ]]; then
        echo "User's code installation succeeded. Reboot required."
        flag_reboot_required

        # We store the updated_version in the flags directory for later use in logging.
        echo "$updated_version" > "$HOME/.expidite/user_code_version"
    fi
}

##############################################################################################################
# Install user's code using `git clone` of either a private or public repository.
##############################################################################################################
install_user_code_from_git_clone() {
    if [ -z "$my_git_repo_url" ] || [ -z "$my_git_branch" ]; then
        stop "Error: my_git_repo_url or my_git_branch is not set in system.cfg"
    fi

    ##########################################################################################################
    # Determine if using SSH (private repo) or HTTPS (public repo)
    ##########################################################################################################
    use_ssh="false"

    # Check if SSH key file is specified and exists
    if [ -n "$my_git_ssh_private_key_file" ] && [ -f "$HOME/.ssh/$my_git_ssh_private_key_file" ]; then
        use_ssh="true"
        echo "Private key file ~/.ssh/$my_git_ssh_private_key_file found. Using SSH for private repository."

        # Ensure the private key has correct permissions
        chmod 600 "$HOME/.ssh/$my_git_ssh_private_key_file"

        # Set the GIT_SSH_COMMAND with timeout and retry options
        export GIT_SSH_COMMAND="ssh -i $HOME/.ssh/$my_git_ssh_private_key_file -o IdentitiesOnly=yes -o ConnectTimeout=10 -o ConnectionAttempts=2"

        # Persist the GIT_SSH_COMMAND in .bashrc if not already present
        if ! grep -qs "export GIT_SSH_COMMAND=" "$HOME/.bashrc"; then
            echo "export GIT_SSH_COMMAND='ssh -i \$HOME/.ssh/$my_git_ssh_private_key_file -o IdentitiesOnly=yes -o ConnectTimeout=10 -o ConnectionAttempts=2'" >> "$HOME/.bashrc"
        fi

        # Ensure known_hosts exists and add GitHub key if necessary
        mkdir -p "$HOME/.ssh"
        chmod 700 "$HOME/.ssh"
        touch "$HOME/.ssh/known_hosts"
        chmod 600 "$HOME/.ssh/known_hosts"
        if ! ssh-keygen -F github.com > /dev/null; then
            echo "Adding GitHub key to known_hosts"
            ssh-keyscan github.com >> "$HOME/.ssh/known_hosts"
        fi
    elif [ -n "$my_git_ssh_private_key_file" ]; then
        warn "SSH key file $my_git_ssh_private_key_file specified but not found at ~/.ssh/$my_git_ssh_private_key_file"
        echo "Falling back to HTTPS for public repository access."
        use_ssh="false"
    else
        echo "No SSH key file specified. Using HTTPS for public repository access."
        use_ssh="false"
    fi

    # Fix the Git repository URL format based on access method (now that use_ssh is determined)
    fixed_git_repo_url=$(fix_my_git_repo "$my_git_repo_url" "$use_ssh")
    echo "Git Repository URL: $fixed_git_repo_url (using $([ "$use_ssh" == "true" ] && echo "SSH" || echo "HTTPS"))"

    ##########################################################################################################
    # Do the Git clone
    ##########################################################################################################
    # [Re-]install the latest version of the user's code in the virtual environment
    # Extract the project name from the URL
    project_name=$(get_pip_package_name "$my_git_repo_url")
    current_version=$(pip show "$project_name" 2>/dev/null | grep Version)

    HASH_FILE="$HOME/.expidite/flags/user-repo-last-hash"

    # On a fresh install, clear any stale hash. If version lookup fails for an existing install,
    # keep the hash so we don't force reinstall/reboot loops.
    if [ "$new_install" == "yes" ] && [ -z "$current_version" ]; then
        rm -f "$HASH_FILE"
        echo "Fresh install detected; cleared cached user repo hash."
    elif [ -z "$current_version" ]; then
        warn "Could not determine installed version for '$project_name' via pip show."
        echo "Proceeding with hash-based change detection using cached hash file."
    else
        echo "Current version: $current_version"
    fi

    # shellcheck source=/dev/null
    source "$HOME/$venv_dir/bin/activate" || stop "Failed to activate virtual environment"

    # 1. Get remote HEAD commit hash using the appropriate URL format
    if [ "$use_ssh" == "true" ]; then
        REMOTE_HASH=$(git ls-remote "$fixed_git_repo_url" "refs/heads/$my_git_branch" | awk '{print $1}')
    else
        REMOTE_HASH=$(git ls-remote "$fixed_git_repo_url" "refs/heads/$my_git_branch" | awk '{print $1}')
    fi

    # 2. Load last-installed hash (if any)
    if [[ -f "$HASH_FILE" ]]; then
        LOCAL_HASH=$(<"$HASH_FILE")
    else
        LOCAL_HASH=""
    fi
    echo "Remote and local hashes: $REMOTE_HASH $LOCAL_HASH"

    # 3. Compare and install only if changed (or if [ "$new_install" == "yes" ])
    if [[ "$REMOTE_HASH" != "$LOCAL_HASH" || "$new_install" == "yes" ]]; then
        echo "Detected new commit $REMOTE_HASH on branch $my_git_branch."

        # We don't return exit code 1 if the install fails, because we want to continue with the rest of the
        # script and this can happen due to transient network issues causing github.com name resolution to
        # fail.
        install_success="false"

        save_expidite_version

        # Use appropriate URL scheme based on access method
        if [ "$use_ssh" == "true" ]; then
            # For SSH URLs, pip expects git+ssh:// format
            # Convert git@github.com:owner/repo.git to ssh://git@github.com/owner/repo.git
            ssh_url="${fixed_git_repo_url/github.com:/github.com/}"
            pip_url="git+ssh://$ssh_url@$my_git_branch"
            if pip_install "${PIP_HEAL_ARGS[@]}" "$pip_url"; then
                install_success="true"
            else
                echo "Failed to install $pip_url"
            fi
        else
            # For HTTPS URLs, pip expects git+ prefix
            pip_url="git+$fixed_git_repo_url@$my_git_branch"
            if pip_install "${PIP_HEAL_ARGS[@]}" "$pip_url"; then
                install_success="true"
            else
                echo "Failed to install $pip_url"
            fi
        fi

        restore_expidite_if_overridden

        # Only cache the new hash if installation was successful
        if [ "$install_success" == "true" ]; then
            echo "$REMOTE_HASH" > "$HASH_FILE"
            # Flushed for the same reason install_expidite flushes its hash: pip_install has already synced
            # the package, and this sync is what stops a power cut recovering a filesystem where the hash
            # says "installed" but the package it names never landed.
            sync
            echo "Installation complete; hash updated."

            # Only set reboot flag if installation succeeded AND hash actually changed
            echo "User's code hash has changed and installation succeeded. Reboot required."
            flag_reboot_required
        else
            echo "Installation failed; hash NOT updated to prevent masking failures."
            echo "No reboot will be triggered due to installation failure."
        fi
    else
        echo "No changes on $my_git_branch ($REMOTE_HASH). Skipping install."
    fi

    # Re-resolve package name after install (may not have been installed before).
    project_name=$(get_pip_package_name "$my_git_repo_url")
    updated_version=$(pip show "$project_name" 2>/dev/null | grep Version)
    echo "User's code installation attempt completed. Current version: $updated_version"

    # We store the updated_version in the flags directory for later use in logging
    echo "$updated_version" > "$HOME/.expidite/user_code_version"
}

##############################################################################################################
# Make log storage volatile to reduce SD card writes
# This is configurable via system.cfg
# Logs then get written to /run/log/journal which is a tmpfs and managed to a maximum size of 50M (less on
# devices with under 1.5GB of RAM)
##############################################################################################################
set_log_storage_volatile() {
    if [ "$enable_volatile_logs" != "Yes" ]; then
        echo "Skip making storage volatile as enable_volatile_logs is not set to 'Yes'."
        return
    fi
    journal_mode="volatile"
    changes_made=0
    if ! grep -q "Storage=$journal_mode" /etc/systemd/journald.conf; then
        echo "Storage=$journal_mode not set in /etc/systemd/journald.conf; setting it."
        sudo sed -i 's/#Storage=.*/Storage='$journal_mode'/' /etc/systemd/journald.conf
        sudo sed -i 's/Storage=.*/Storage='$journal_mode'/' /etc/systemd/journald.conf
        changes_made=1
    fi
    # Keep journald smaller on low-memory devices.
    total_mem_mb=$(get_total_mem_mb)
    if [ "$total_mem_mb" -le 700 ]; then
        journal_size="20M"
    elif [ "$total_mem_mb" -le 1500 ]; then
        journal_size="30M"
    else
        journal_size="50M"
    fi
    if ! grep -q "SystemMaxUse=$journal_size" "/etc/systemd/journald.conf"; then
        echo "SystemMaxUse=$journal_size not set in /etc/systemd/journald.conf; setting it."
        sudo sed -i 's/#SystemMaxUse=.*/SystemMaxUse='$journal_size'/' /etc/systemd/journald.conf
        sudo sed -i 's/SystemMaxUse=.*/SystemMaxUse='$journal_size'/' /etc/systemd/journald.conf
        changes_made=1
    fi
    # Set #MaxLevelConsole= to debug
    if ! grep -q "MaxLevelConsole=debug" "/etc/systemd/journald.conf"; then
        echo "MaxLevelConsole=debug not set in /etc/systemd/journald.conf; setting it."
        sudo sed -i 's/#MaxLevelConsole=.*/MaxLevelConsole=debug/' /etc/systemd/journald.conf
        sudo sed -i 's/MaxLevelConsole=.*/MaxLevelConsole=debug/' /etc/systemd/journald.conf
        changes_made=1
    fi
    # Restart the journald service if changes were made
    if [ $changes_made -eq 1 ]; then
        echo "Changes made to journald configuration; restarting the service."
        sudo systemctl restart systemd-journald
    fi
}

##############################################################################################################
# Create RAM disk
#
# If we're running off an SD card, we use a ramdisk instead of the SD card for the /expidite directory.
# If we're running off an SSD, we mount /expidite on the SSD.
##############################################################################################################
create_mount() {
    mountpoint="/expidite"

    # Create the mount point directory if it doesn't exist
    # We have to do this before we put it in fstab and call sudo mount -a, otherwise it will fail
    if [ ! -d "$mountpoint" ]; then
        echo "Creating $mountpoint"
        sudo mkdir -p $mountpoint
        sudo chown -R $SERVICE_USER:$SERVICE_USER $mountpoint
    fi

    # The diagnostics mountpoint is always on disk, so that it survives reboot. This is OK because its use is
    # very limited - only for when diagnostics are saved when rebooting as a recovery action.
    diags_mountpoint="/expidite-diags"
    sudo mkdir -p $diags_mountpoint
    sudo chown -R $SERVICE_USER:$SERVICE_USER $diags_mountpoint

    # The spool directory is always on disk, so that data queued for upload survives reboot. It is only
    # written to during network outages, under memory pressure and at shutdown, so the SD-card wear from
    # normal operation is negligible.
    spool_mountpoint="/expidite-spool"
    sudo mkdir -p $spool_mountpoint
    sudo chown -R $SERVICE_USER:$SERVICE_USER $spool_mountpoint

    # Are we mounting on SSD or RAM disk? Decide by where the root filesystem lives, not by whether any SSD
    # is mounted: a device booting from SD with a USB SSD attached for extra storage still needs the RAM disk.
    # Anything other than a clear SSD root (including an ambiguous /dev/root) falls through to the RAM disk.
    root_dev=$(findmnt -n -o SOURCE /)
    if [[ "$root_dev" == /dev/sd* || "$root_dev" == /dev/nvme* ]]; then
        echo "Root filesystem is on SSD ($root_dev); no further action reqd."
    else
        echo "Running on SD card. Mount the RAM disk."
        total_mem_mb=$(get_total_mem_mb)
        if [ "$total_mem_mb" -le 700 ]; then
            mount_size="128M"
        elif [ "$total_mem_mb" -le 1500 ]; then
            mount_size="256M"
        else
            mount_size="1200M"
        fi
        echo "Detected RAM: ${total_mem_mb}MB. Using tmpfs size $mount_size."
        if grep -Eqs "$mountpoint.*$mount_size" /etc/fstab; then
            echo "The mount point already exists in fstab with the correct size."
        else
            # If it doesn't exist, we delete any lines that start with "tmpfs /expidite" to clean out old
            # config, such as mounts with the wrong size.
            sudo sed -i '/^tmpfs \/expidite/d' /etc/fstab

            # ...and then add the new lines
            fstab_entry="tmpfs $mountpoint tmpfs defaults,size=$mount_size,uid=$SERVICE_USER,gid=$SERVICE_USER 0 0"
            echo "$fstab_entry"

            # Create the mount
            sudo mount -t tmpfs -o size=$mount_size tmpfs $mountpoint

            # Add the mount to fstab. Terminate the last line first: if /etc/fstab does not end in a newline,
            # our entry would be appended onto the end of that line.
            if [ -n "$(sudo tail -c1 /etc/fstab)" ]; then
                echo | sudo tee -a /etc/fstab > /dev/null
            fi
            echo "$fstab_entry" | sudo tee -a /etc/fstab > /dev/null
            sudo systemctl daemon-reload
            # Recommended sleep before mount -a to allow systemd to complete
            sleep 1
            sudo mount -a
            echo "The expidite mount point has been added to fstab."
        fi

        configure_swap
    fi
}

##############################################################################################################
# Configure swap to use zram only. We want to protect the SD card by minimising disk writes, so swap must
# never go to a file on the SD card, but compressed swap in RAM (zram) is useful headroom under memory
# pressure.
#
# On trixie:
# - rpi-swap's default mechanism can back zram with a /var/swap file on the SD card; here the drop-in
#   restricts it to zram only, from the next boot. zram is considered a better mechanism than fully disabling
#   swap because it allows the kernel to compress memory pages and free up RAM under memory pressure, without
#   writing to the SD card.
# On bookworm:
# - dphys-swapfile swaps to /var/swap, so we disable it; bookworm then has no swap, as rpi-swap is not
#   available. Writing the drop-in on bookworm is harmless and takes effect if the device is later upgraded.
##############################################################################################################
configure_swap() {
    # Older installer versions masked swap.target, which would also stop zram swap from being activated.
    sudo systemctl unmask swap.target || true

    swap_dropin="/etc/rpi/swap.conf.d/90-expidite.conf"
    if ! grep -qs "^Mechanism=zram$" "$swap_dropin"; then
        sudo mkdir -p /etc/rpi/swap.conf.d
        printf '[Main]\nMechanism=zram\n' | sudo tee "$swap_dropin" > /dev/null
        echo "Configured rpi-swap with Mechanism=zram."
    fi

    if systemctl is-enabled --quiet dphys-swapfile 2>/dev/null; then
        sudo systemctl disable --now dphys-swapfile && echo "Disabled dphys-swapfile."
    fi

    # rpi-swap keeps /var/swap attached to a loop device until reboot; leave it to the next installer run.
    if [ -z "$(sudo losetup -j /var/swap 2>/dev/null)" ]; then
        sudo rm -f /var/swap
    fi
}

##############################################################################################################
# Persist minimal evidence across reboots. The service records this boot when it starts, then records an
# orderly shutdown after expidite.service has stopped. Before=expidite.service creates the required reverse
# stop ordering; normal systemd dependencies keep the filesystem and journal available.
##############################################################################################################
install_boot_history_service() {
    SERVICE_USER="bee-ops"
    SERVICE_HOME="/home/$SERVICE_USER"
    PYTHON_BIN="$SERVICE_HOME/$venv_dir/bin/python"
    BOOT_HISTORY_SCRIPT="$SERVICE_HOME/$venv_dir/scripts/boot_history.py"
    BOOT_HISTORY_SERVICE_FILE="/etc/systemd/system/expidite-boot-history.service"

    sudo tee "$BOOT_HISTORY_SERVICE_FILE" > /dev/null << EOF
[Unit]
Description=Expidite boot history recorder
# Deliberately not After=time-sync.target, which waits for NTP sync: record the boot straight away, so that a
# reset during that wait still leaves evidence of this boot.
Before=expidite.service
RequiresMountsFor=/expidite-diags
RefuseManualStop=yes

[Service]
Type=oneshot
RemainAfterExit=yes
# A oneshot has no start timeout by default, and expidite.service waits for this unit to start. Bound
# both hooks so a hung write on a failing SD card can't block data collection or delay shutdown.
TimeoutStartSec=30
TimeoutStopSec=30
User=$SERVICE_USER
ExecStart=$PYTHON_BIN $BOOT_HISTORY_SCRIPT record-boot
ExecStop=$PYTHON_BIN $BOOT_HISTORY_SCRIPT record-shutdown

[Install]
WantedBy=multi-user.target
EOF

    sudo systemctl daemon-reload
    sudo systemctl enable --now expidite-boot-history.service
}

##############################################################################################################
# Enable the I2C interface
#
# Runs:	sudo raspi-config nonint do_i2c 0
##############################################################################################################
enable_i2c() {
    if [ "$enable_i2c" == "Yes" ]; then
        # Only run do_i2c when I2C is off, because we've seen /boot/firmware/config.txt corrupted, possibly by
        # this edit racing something else. get_i2c only reads config.txt, from wherever this OS keeps it, and
        # prints 0 when I2C is on. The lsmod check skips even that once i2c-dev is loaded.
        if lsmod | grep -q "^i2c_dev" || [ "$(sudo raspi-config nonint get_i2c)" == "0" ]; then
            echo "I2C interface is already enabled."
        else
            sudo raspi-config nonint do_i2c 0
            echo "I2C interface enabled."
        fi
    fi
}

##############################################################################################################
# Turn Bluetooth on if system.cfg sets enable_bluetooth="Yes", otherwise off.
#
# We mask the service and rfkill-block the radio (systemd-rfkill keeps the block over reboots) rather than set
# dtoverlay=disable-bt, because we've seen /boot/firmware/config.txt corrupted by edits (see enable_i2c), and
# this way needs no reboot. A failed step is reported and the function returns 1, but setup continues.
##############################################################################################################
enable_bluetooth() {
    local failed=() state
    if [ "$enable_bluetooth" == "Yes" ]; then
        # Unblock the radio first so that bluetoothd can power the adapter on when it starts
        sudo rfkill unblock bluetooth || failed+=("rfkill unblock")
        sudo systemctl unmask bluetooth.service || failed+=("unmask")
        sudo systemctl enable --now bluetooth.service || failed+=("enable --now")
        state="on"
    else
        sudo systemctl mask --now bluetooth.service || failed+=("mask --now")
        sudo rfkill block bluetooth || failed+=("rfkill block")
        state="off"
    fi
    if [ ${#failed[@]} -gt 0 ]; then
        warn "Bluetooth may not be fully $state. These steps failed: ${failed[*]}"
        return 1
    fi
    echo "Bluetooth is $state."
}

##############################################################################################################
# Set hostname to "expidite-<device_id>"
# The device_id is the wlan0 mac address with the colons removed
##############################################################################################################
set_hostname() {
    if [ ! -f /sys/class/net/wlan0/address ]; then
        echo "Error: wlan0 interface not found."
        return 1
    fi
    mac_address=$(cat /sys/class/net/wlan0/address)
    device_id=$(echo "$mac_address" | tr -d ':')

    # Set the hostname to expidite-<device_id>
    new_hostname="expidite-$device_id"

    # Check if the hostname is already set correctly
    current_hostname=$(hostname)
    if [ "$current_hostname" == "$new_hostname" ]; then
        echo "Hostname is already set to $new_hostname."
        return 0
    fi

    # Set the new hostname
    echo "Setting hostname to $new_hostname..."
    sudo hostnamectl set-hostname "$new_hostname" || stop "Failed to set hostname"

    # Update /etc/hosts file
    if ! grep -q "$new_hostname" /etc/hosts; then
        echo "Updating /etc/hosts file..."
        # Remove any line starting with "127.0.1.1"
        sudo sed -i '/^127\.0\.1\.1/d' /etc/hosts
        # Insert the new hostname at the end of the file. Terminate the last line first: if /etc/hosts
        # does not end in a newline, our entry would be appended onto the end of that line.
        if [ -n "$(sudo tail -c1 /etc/hosts)" ]; then
            echo | sudo tee -a /etc/hosts > /dev/null
        fi
        echo "127.0.1.1 $new_hostname" | sudo tee -a /etc/hosts > /dev/null
    fi
}

##############################################################################################################
# Create an alias for the bcli command
##############################################################################################################
alias_bcli() {
    # Create an alias for the bcli command
    if ! grep -qs "alias bcli=" "$HOME/.bashrc"; then
        echo "alias bcli='source ~/$venv_dir/bin/activate && bcli'" >> ~/.bashrc
        echo "Alias for bcli created in .bashrc."
    else
        echo "Alias for bcli already exists in .bashrc."
    fi
    # shellcheck source=/dev/null
    source ~/.bashrc
}

##############################################################################################################
# Wait for NTP sync. We must do this before starting RpiCore, otherwise it may attempt to connect to Azure
# with an incorrect system clock, which will fail. But don't wait indefinitely as that would prevent testing
# on a device with no connectivity.
##############################################################################################################
wait_for_ntp_sync() {
  MAX_WAIT=60
  WAITED=0

  until [ -f /run/systemd/timesync/synchronized ]; do
      if [ "$WAITED" -ge "$MAX_WAIT" ]; then
          echo "WARNING: NTP sync timed out after ${MAX_WAIT}s, continuing anyway"
          break
      fi
      sleep 2
      WAITED=$((WAITED + 2))
  done
}

##############################################################################################################
# Make time-sync.target wait for NTP sync at boot, so expidite.service (After=time-sync.target) starts with a
# correct clock. Without systemd-time-wait-sync.service, time-sync.target is reached as soon as timesyncd
# starts, with the stale clock timesyncd restored at boot. By default the service waits forever, which would
# stop an offline device ever starting RpiCore, so bound the wait. On timeout the service fails and
# time-sync.target is reached anyway, because After= only orders. It only delays units ordered after
# time-sync.target, not boot.
##############################################################################################################
enable_wait_for_ntp_sync_at_boot() {
    TIME_WAIT_SYNC_DROPIN_DIR="/etc/systemd/system/systemd-time-wait-sync.service.d"

    sudo mkdir -p "$TIME_WAIT_SYNC_DROPIN_DIR"
    sudo tee "$TIME_WAIT_SYNC_DROPIN_DIR/expidite.conf" > /dev/null << EOF
[Service]
TimeoutStartSec=90
EOF
    sudo systemctl daemon-reload
    sudo systemctl enable systemd-time-wait-sync.service
}

##############################################################################################################
# Install expidite as a systemd service for automatic restart on failure.
# The service file is generated here (not a static template) because it needs venv_dir and my_start_script
# values from system.cfg.
##############################################################################################################
install_expidite_service() {
    SERVICE_FILE="/etc/systemd/system/expidite.service"
    SERVICE_USER="bee-ops"
    SERVICE_HOME="/home/$SERVICE_USER"
    PYTHON_BIN="$SERVICE_HOME/$venv_dir/bin/python"

    sudo tee "$SERVICE_FILE" > /dev/null << EOF
[Unit]
Description=Expidite
# Start after NTP sync, so timestamped filenames and logs are correct. enable_wait_for_ntp_sync_at_boot holds
# time-sync.target back until the clock is synced, or for at most 90s with no network.
# network-online.target is only a soft ordering hint (Wants=, not Requires=): with no network the
# wait-online service times out (~60s) and boot proceeds anyway, so RpiCore always starts and spools
# offline. Shutdown does no network I/O - the graceful stop spills any unsent data to the disk spool.
After=time-sync.target network-online.target
Wants=network-online.target
# If it crashes 5 times within 10 minutes, stop restarting to prevent a boot loop.
# systemd will log a warning; manual intervention or a hardware reboot will clear the limit.
StartLimitIntervalSec=600
StartLimitBurst=5

[Service]
User=$SERVICE_USER
WorkingDirectory=$SERVICE_HOME/.expidite
Environment="HOME=$SERVICE_HOME"
Environment="OMP_WAIT_POLICY=PASSIVE"
ExecStart=$PYTHON_BIN -m $my_start_script
# Watchdog: systemd kills and restarts if the process doesn't notify within this time.
WatchdogSec=60s
NotifyAccess=main
# Restart after failure or if killed by a signal (e.g. pkill -9).
Restart=always
RestartSec=30
# Give the process up to 60s to start (e.g. if NTP sync is unavailable because there is no network).
TimeoutStartSec=60
# Set STOP_EXPIDITE_FLAG before systemd SIGTERMs the cgroup. systemd signals every process in the cgroup at
# once, so an in-flight rpicam-vid dies and its sensor thread logs a fault before RpiCore's SIGTERM handler can
# set the flag - which _SuppressShutdownFaultsFilter relies on to drop that expected teardown noise. ExecStop
# runs to completion before the signal is sent, closing that race. The MAINPID check skips the touch when the
# process has already exited on its own (a crash), so a stale flag cannot suppress real faults. $$ is systemd's
# escape for a literal $, leaving MAINPID for sh to read from the environment systemd provides. The leading -
# means a failed touch (e.g. read-only filesystem) is ignored rather than leaving the unit in the failed state.
ExecStop=-/bin/sh -c 'if [ -n "\$\$MAINPID" ]; then touch $SERVICE_HOME/.expidite/flags/STOP_EXPIDITE_FLAG; fi'
# Give the process up to 4 minutes to clean up on shutdown (graceful stop can take ~3 minutes).
TimeoutStopSec=240
StandardOutput=journal
StandardError=journal
SyslogIdentifier=EXPIDITE

[Install]
WantedBy=multi-user.target
EOF

    sudo systemctl daemon-reload
    sudo systemctl enable expidite.service
    echo "expidite.service installed and enabled."
}

##############################################################################################################
# Remove expidite as a systemd service.
##############################################################################################################
remove_expidite_service() {
    SERVICE_FILE="/etc/systemd/system/expidite.service"

    if [ ! -f "$SERVICE_FILE" ]; then
        echo "expidite.service is not installed; nothing to remove."
        return
    fi

    # Stop the service if it is currently running.
    if systemctl is-active --quiet expidite.service; then
        sudo systemctl stop expidite.service || warn "failed to stop expidite.service"
    fi

    # Disable the service so it no longer starts automatically.
    sudo systemctl disable expidite.service || warn "failed to disable expidite.service"

    # Remove the service file and reload the daemon.
    sudo rm -f "$SERVICE_FILE"
    sudo systemctl daemon-reload
    echo "expidite.service removed."
}

##############################################################################################################
# Install the expidite management service (IoT Hub) as a systemd service.
##############################################################################################################
install_management_service() {
    MGMT_SERVICE_FILE="/etc/systemd/system/expidite-management.service"
    SERVICE_HOME="/home/$SERVICE_USER"
    PYTHON_BIN="$SERVICE_HOME/$venv_dir/bin/python"

    sudo tee "$MGMT_SERVICE_FILE" > /dev/null << EOF
[Unit]
Description=Expidite Management Service
After=network-online.target
Wants=network-online.target
# Prefer to start after the clock is NTP-synced: IoT Hub auth uses time-based SAS tokens that a wrong
# clock would invalidate. This cannot stop the service starting: with no NTP sync, time-sync.target is still
# reached after at most 90s (see enable_wait_for_ntp_sync_at_boot). The IoT Hub client also retries on its
# own, so a not-yet-synced clock is self-healing.
After=time-sync.target
[Service]
User=$SERVICE_USER
WorkingDirectory=$SERVICE_HOME/.expidite
Environment="HOME=$SERVICE_HOME"
ExecStart=$PYTHON_BIN -m expidite_rpi.management.management_service
Restart=always
RestartSec=10
TimeoutStopSec=10
StandardOutput=journal
StandardError=journal
SyslogIdentifier=EXPIDITE-MGMT
[Install]
WantedBy=multi-user.target
EOF

    sudo systemctl daemon-reload
    sudo systemctl enable expidite-management.service
}

##############################################################################################################
# Remove the expidite management service systemd service.
##############################################################################################################
remove_management_service() {
    MGMT_SERVICE_FILE="/etc/systemd/system/expidite-management.service"

    if [ ! -f "$MGMT_SERVICE_FILE" ]; then
        echo "expidite-management.service is not installed; nothing to remove."
        return
    fi

    if systemctl is-active --quiet expidite-management.service; then
        sudo systemctl stop expidite-management.service || warn "failed to stop expidite-management.service"
    fi

    sudo systemctl disable expidite-management.service || warn "failed to disable expidite-management.service"
    sudo rm -f "$MGMT_SERVICE_FILE"
    sudo systemctl daemon-reload
    echo "expidite-management.service removed."
}

##############################################################################################################
# Verify that what we just installed can actually be imported, before anything acts on it.
#
# A pip install can complete - or appear to - and still leave a package that imports but does nothing. The
# case that motivated this: a power cut shortly after an install leaves the tree fully present with every .py
# file zero length (see pip_install above). A zero-byte .py file is a *valid empty module*, so nothing earlier
# in this script notices: pip reports success, `pip show` reports a version, and `ls` shows every file there.
#
# So we check semantically rather than structurally, by importing what the two services actually import:
#   - `from expidite_rpi import RpiCore` is what expidite.service's start script does. Against a zeroed
#     package this raises ImportError - the failure that took the fleet down.
#   - importing the management service module is what expidite-management.service does. Against a zeroed
#     package that module is empty, so systemd's `python -m ...` runs nothing and exits 0; the service then
#     restarts every 10s forever while logging nothing at all, which is far harder to spot than a crash.
#     Importing it here is side-effect free because its main() is guarded by __name__ == "__main__".
#
# A structural check (scanning for zero-byte .py files) would be the wrong tool: legitimately empty
# __init__.py files are common throughout site-packages, so it cannot tell damage from normal.
##############################################################################################################
verify_expidite_install() {
    if expidite_imports_ok; then
        echo "Install verification passed: $EXPIDITE_IMPORT_RESULT"
        rm -f "$HOME/.expidite/flags/install_verification_failed"
        return 0
    fi

    # Record the failure where both a human and the next installer run can find it.
    {
        echo "Install verification failed at $(date -Is)"
        echo "$EXPIDITE_IMPORT_RESULT"
    } > "$HOME/.expidite/flags/install_verification_failed"
    sync

    echo "!!! INSTALL VERIFICATION FAILED !!!"
    echo "The installed expidite package is present but not usable:"
    echo "$EXPIDITE_IMPORT_RESULT"
    echo "Suppressing the pending reboot and leaving expidite.service stopped."
    echo "The next installer run will repair it; if this run was triggered by cron, reboot to trigger one."
    return 1
}

# True (exit 0) when a reboot has been flagged and automatic reboots have not been disabled by the
# cyclical-reboot guard. This is the single reboot-gating predicate: reboot_if_required uses it too, so
# auto_start_if_requested's skip-start decision can never disagree with the actual reboot decision.
#
# A failed install verification also suppresses the reboot. Rebooting does not repair a broken install, and
# rebooting into one is precisely what turns a single bad install into the cyclical reboot we are trying to
# prevent: the device comes up, the service cannot start, the installer runs again from @reboot cron, and
# round it goes. A device left up with a broken package is diagnosable; one in a reboot loop is not. That
# deliberately also suppresses any reboot owed to an OS package update in the same run - a pending OS reboot
# is a lesser problem than an unbreakable reboot loop, and it will be taken on the next clean install.
reboot_is_pending() {
    [ -f "$HOME/.expidite/flags/reboot_required" ] \
        && [ ! -f "$HOME/.expidite/flags/reboot_disabled" ] \
        && [ ! -f "$HOME/.expidite/flags/install_verification_failed" ]
}

##############################################################################################################
# Autostart if requested in system.cfg
#
# Note that this service is also started and stopped from bcli when the user manually starts/stops it.
##############################################################################################################
auto_start_if_requested() {
    if [ "$auto_start" == "Yes" ]; then
        install_expidite_service

        # If this run ends in a reboot, don't start the services now: they would begin collecting data only
        # to be stopped again seconds later by the reboot. The units are enabled, so systemd starts them on
        # the post-reboot boot (and the @reboot crontab entry re-runs this installer as well).
        if [ -f "$HOME/.expidite/flags/install_verification_failed" ]; then
            # Starting it would only burn through StartLimitBurst (5 crashes in 600s) and leave the unit in
            # systemd's failed state, from which it will not restart even once the package is repaired. The
            # unit stays enabled, so a later boot with a good install starts it normally.
            echo "Install verification failed; NOT starting expidite.service. Repair the install first."
        elif reboot_is_pending; then
            echo "Reboot pending at end of install; Expidite RpiCore will auto-start after the reboot."
        else
            # start is idempotent (no-op if already running).
            echo "Auto-starting Expidite RpiCore..."
            if sudo systemctl start expidite.service; then
                echo "Expidite RpiCore started (or already running)."
            else
                warn "systemctl start expidite.service failed; check 'journalctl -u expidite'"
            fi
        fi
    else
        echo "Auto-start is not enabled in system.cfg or not appropriate to this install type."
        run_step remove_expidite_service
    fi

    if [ "$auto_start_management_service" == "Yes" ]; then
        run_step install_management_service

        # Deliberately NOT gated on install verification. This service is the remote-access lifeline (IoT
        # Hub), so on a device we already know to be broken it is the one thing most worth having running.
        # It has no StartLimit, so a failed start costs nothing but a retry every 10s, and if the damage
        # spared its import path it will come up and let us in.
        if reboot_is_pending; then
            echo "Reboot pending at end of install; Expidite Management Service will auto-start after the reboot."
        else
            echo "Auto-starting Expidite Management Service..."
            if sudo systemctl start expidite-management.service; then
                echo "Expidite Management Service started (or already running)."
            else
                warn "failed to start expidite-management.service; check 'journalctl -u expidite-management'"
            fi
        fi
    else
        echo "Auto-start Management Service is not enabled in system.cfg or not appropriate to this install type."
        run_step remove_management_service
    fi
}

##############################################################################################################
# Make this script persistent by adding it to crontab to run on reboot.
##############################################################################################################
make_persistent() {
    if [ "$auto_start" == "Yes" ]; then
        # Run the copy that pip installs in the venv, not this file: on a new device this file is the copy put
        # there by hand, which never gets updated.
        local installer
        installer="$HOME/$venv_dir/scripts/$(basename "${BASH_SOURCE[0]}")"
        if [ ! -f "$installer" ]; then
            echo "Error: $installer not found; leaving crontab unchanged."
            return 1
        fi

        # Delete and re-add the lines for either installer. The script self-logs to syslog (see the logging
        # redirect near the top), so the cron entries do not need to pipe through `logger`.
        crontab -l | grep -vE "(rpi|zero)_installer\.sh" | crontab -
        echo "Script added to crontab to run on reboot and at 2am Monday morning."
        (crontab -l 2>/dev/null; echo "@reboot /bin/bash $installer reboot") | crontab -
        (crontab -l 2>/dev/null; echo "0 2 * * 1 /bin/bash $installer os_update") | crontab -
    fi
}

##############################################################################################################
# Install led-manager.service if system.cfg sets manage_leds="Yes", otherwise remove it.
#
# The service file is generated here (not a static template) because it needs venv_dir from system.cfg. It is
# rewritten, and the service restarted, only when it differs from what is generated, so a change to venv_dir
# or to this function reaches devices on which the service is already installed.
#
# A matching file does not prove that the service is set up: every run makes sure it is enabled and running,
# or stopped and removed, so that a step that failed on one run is tried again on the next.
#
# The service must not be left behind when LED management is turned off: nothing would then write
# LED_STATUS, and led_control.py shows solid red when that file is missing. Stopping led_control.py also
# leaves the red LED on, until the next reboot. GPIO 16 and 26 are left alone, because "No" may mean that
# something else drives them.
##############################################################################################################
install_leds_service() {
    if [ "$manage_leds" == "Yes" ]; then
        local service_file="/etc/systemd/system/led-manager.service"
        local led_script="$HOME/$venv_dir/scripts/led_control.py"
        local unit
        # led_control.py uses only the standard library, so it runs with the system Python.
        unit=$(cat << EOF
[Unit]
Description=LED Manager Service
After=multi-user.target

[Service]
User=$(id -un)
ExecStart=/usr/bin/python3 $led_script
Restart=on-failure
RestartSec=2
LimitNOFILE=1024

[Install]
WantedBy=multi-user.target
EOF
)
        if [ ! -f "$led_script" ]; then
            echo "Error: led_control.py script not found in $HOME/$venv_dir/scripts/"
            return
        fi
        if [ -f "$service_file" ] && [ "$(cat "$service_file")" == "$unit" ]; then
            echo "led-manager.service file is up to date."
        else
            printf '%s\n' "$unit" | sudo tee "$service_file" > /dev/null
            sudo systemctl daemon-reload
            sudo systemctl restart led-manager.service || stop "Failed to start led-manager.service"
            echo "led-manager.service file written and the service restarted."
        fi
        # Does nothing if the service is already enabled and running.
        if ! sudo systemctl enable --now led-manager.service; then
            warn "failed to enable and start led-manager.service; the next run tries again."
            return 1
        fi
        echo "led-manager.service is enabled and running."
    else
        echo "LED management is not enabled in system.cfg."
        remove_leds_service
    fi
}

remove_leds_service() {
    local service_file="/etc/systemd/system/led-manager.service"

    # Ask systemd as well as looking for the file, so that a service running without its file is stopped.
    if [ ! -f "$service_file" ] && ! systemctl is-active --quiet led-manager.service; then
        echo "led-manager.service is not installed; nothing to remove."
        return
    fi

    # Stopping a service that is not running succeeds. If the stop fails, keep the file, so that the next run
    # finds the service and tries again.
    if ! sudo systemctl stop led-manager.service; then
        warn "failed to stop led-manager.service; leaving it for the next run to try again."
        return 1
    fi
    # A failed disable leaves only a link to the removed file, which systemd cannot start.
    sudo systemctl disable led-manager.service || warn "failed to disable led-manager.service"
    sudo rm -f "$service_file"
    sudo systemctl daemon-reload
    echo "led-manager.service removed."
}

##############################################################################################################
# Take an exclusive lock, so only one installer run is ever in flight.
#
# This script is launched from three places - the @reboot crontab entry, the weekly os_update crontab entry,
# and by hand over SSH - and nothing prevented two of them overlapping. Two concurrent `pip install`s into
# the same venv is a direct route to a mangled site-packages: they uninstall and unpack the same files
# underneath each other, and pip has no cross-process locking of its own. A device stuck in a reboot loop
# makes the overlap likely rather than theoretical, because each boot fires another @reboot run while the
# previous one may still be working through a slow install.
#
# -n (non-blocking) rather than waiting: if another run already holds the lock then the work is already being
# done, and queueing a second run behind it would only pile up cron invocations. We exit 0 because this is a
# normal outcome, not a failure.
#
# The lock is taken before stop_expidite_service so a duplicate run cannot stop data collection and then
# discover it has nothing to do. It is released automatically when the script exits and fd 9 is closed, so a
# killed or power-cut run leaves no stale lock behind.
##############################################################################################################
acquire_installer_lock() {
    if ! command -v flock >/dev/null 2>&1; then
        warn "flock not available; proceeding without an installer lock."
        return 0
    fi

    mkdir -p "$HOME/.expidite"
    exec 9>"$HOME/.expidite/installer.lock"
    if ! flock -n 9; then
        echo "Another installer run is already in progress; exiting so we do not install over it."
        exit 0
    fi
    echo "Installer lock acquired."
}

##############################################################################################################
# Reboot if required
##############################################################################################################
reboot_if_required() {
    # Check if reboots are disabled due to too many failures
    if [ -f "$HOME/.expidite/flags/reboot_disabled" ]; then
        echo "Automatic reboots are disabled due to repeated failures."
        echo "Manual intervention required. Check logs and run 'rm $HOME/.expidite/flags/reboot_disabled' to re-enable."
        return
    fi

    # Same predicate that auto_start_if_requested used to decide whether to skip starting the services.
    if reboot_is_pending; then
        # Increment reboot counter
        REBOOT_COUNT_FILE="$HOME/.expidite/flags/reboot_count"
        REBOOT_TIMESTAMP_FILE="$HOME/.expidite/flags/last_reboot_time"

        if [ -f "$REBOOT_COUNT_FILE" ]; then
            reboot_count=$(<"$REBOOT_COUNT_FILE")
            reboot_count=$((reboot_count + 1))
        else
            reboot_count=1
        fi

        echo "$reboot_count" > "$REBOOT_COUNT_FILE"
        date +%s > "$REBOOT_TIMESTAMP_FILE"
        # These two files ARE the cyclical-reboot guard. `sudo reboot` syncs on a clean shutdown, but if this
        # boot instead ends in a power cut or a watchdog reset the counter is lost and the guard silently
        # forgets how many times it has already gone round - the one failure it exists to stop.
        sync

        echo "Reboot required. This will be reboot #$reboot_count. Rebooting now..."
        BOOT_HISTORY_PYTHON="$HOME/$venv_dir/bin/python"
        BOOT_HISTORY_SCRIPT="$HOME/$venv_dir/scripts/boot_history.py"
        "$BOOT_HISTORY_PYTHON" "$BOOT_HISTORY_SCRIPT" record-request \
            "rpi_installer requested reboot #$reboot_count"
        if ! sudo reboot; then
            warn "reboot command failed."
        fi
    else
        echo "No reboot required."
        # We can safely reset the reboot counter here
        REBOOT_COUNT_FILE="$HOME/.expidite/flags/reboot_count"
        if [ -f "$REBOOT_COUNT_FILE" ]; then
            rm "$REBOOT_COUNT_FILE"
        fi
    fi
}

##############################################################################################################
#
# Main script execution to configure a RPi device suitable for long-running RpiCore operations
#
##############################################################################################################
echo_header "Starting RPi installer.  (os_update=$os_update)"
run_step exit_if_run_as_root
# Before anything with side effects: exit_if_run_as_root comes first only because running as root would take
# the lock under the wrong $HOME.
acquire_installer_lock
run_step ensure_passwordless_sudo
run_step check_prerequisites "Check pre-requisites"
cd "$HOME/.expidite" || stop "Failed to change directory to $HOME/.expidite"
run_step export_system_cfg # Before stagger_os_update, which needs venv_dir
run_step stagger_os_update
run_step wait_after_boot
run_step stop_expidite_service
run_step set_leds_start
run_step install_ssh_keys "Install SSH keys"
run_step create_and_activate_venv # Sets os_update=yes if creating a new venv
if [ "$os_update" == "yes" ]; then
    run_step install_os_packages "Install OS packages"
    run_step install_ufw
fi
run_step install_expidite "Install expidite from GitHub"
run_step install_user_code "Install user's code"
# Immediately after the installs, so the verdict sits next to the install output in the log, and before
# anything downstream (service starts, the reboot) acts on what was installed.
run_step verify_expidite_install
run_step set_log_storage_volatile
run_step create_mount
run_step install_boot_history_service
run_step enable_wait_for_ntp_sync_at_boot
run_step enable_i2c
run_step enable_bluetooth
run_step alias_bcli
run_step set_hostname
run_step wait_for_ntp_sync
run_step auto_start_if_requested
run_step make_persistent
run_step install_leds_service
run_step reboot_if_required
run_step set_leds_end

# Add a flag file in the .expidite directory to indicate that the installer has run
# We use the timestamp on this flag to determine the last update time
touch "$HOME/.expidite/flags/rpi_installer_ran"
echo "Expidite RPi installer completed successfully."

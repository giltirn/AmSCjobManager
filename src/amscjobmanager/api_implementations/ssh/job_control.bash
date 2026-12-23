# Manage a job from a short SSH command. The detached supervisor inherits the
# submission lock and publishes acceptance before executing the user's script.
set -euo pipefail
umask 077
export LC_ALL=C

# Print the Linux start time of a live session leader. The boot ID and start
# time together distinguish the recorded supervisor from a reused PID.
sessionStart() {
    local pid=$1 stat
    local -a fields
    IFS= read -r stat < "/proc/$pid/stat" || return 1
    read -r -a fields <<< "${stat##*) }"
    [[ ${fields[0]} != Z && ${fields[2]} == "$pid" && ${fields[3]} == "$pid" ]] || return 1
    printf '%s\n' "${fields[19]}"
}

recordState() {
    local state_file
    state_file=$(mktemp -- "$job/.state-XXXXXXXX")
    printf '%s\n' "$*" > "$state_file"
    mv -fT -- "$state_file" "$job/state"
}

# MPI launchers can put ranks in separate process groups within the session.
# Exclude zombie-only groups and, for file mode, the supervisor's own group.
liveSessionGroups() {
    ps -eo pgid=,sid=,stat= | awk -v sid="$1" -v skip="${2:-}" '
        $2 == sid && $1 != skip && $3 !~ /^Z/ && !seen[$1]++ {print $1}
    '
}

signalSessionGroups() {
    local signal=$1 groups=$2 skip=$3 group
    while read -r group; do
        if [[ -n $group && $group != "$skip" ]]; then
            kill -"$signal" -- "-$group" || :
        fi
    done <<< "$groups"
}

stopSession() {
    local pid=$1 start=$2 keep_supervisor=$3 skip="" groups attempt
    if [[ $keep_supervisor == yes ]]; then
        skip=$pid
        groups=$(liveSessionGroups "$pid" "$skip") || return 1
        if [[ -n $groups ]]; then
            signalSessionGroups TERM "$groups" "$skip"
            sleep 1
        fi
    elif [[ -f $job/term-aware ]]; then
        kill -TERM -- "-$pid" || :
        sleep 1
    fi

    groups=$(liveSessionGroups "$pid" "$skip") || return 1
    if [[ -n $groups && $(sessionStart "$pid" 2>/dev/null || :) != "$start" ]]; then
        printf '%s\n' 'SSH supervisor disappeared while its job session was active' >&2
        return 1
    fi
    signalSessionGroups KILL "$groups" "$pid"
    if [[ $keep_supervisor == no && -n $groups ]]; then
        kill -KILL -- "-$pid" || :
    fi
    for ((attempt=0; attempt<50; attempt++)); do
        groups=$(liveSessionGroups "$pid" "$skip") || return 1
        [[ -n $groups ]] || return 0
        sleep .1
    done
    printf '%s\n' 'SSH job session is still running after cancellation' >&2
    return 1
}

runPayload() {
    # Open the already checked output exclusively so a job cannot overwrite a log.
    cd -- "$rundir" && set -o noclobber && exec /bin/bash "$job/script" > "$logfile" 2>&1
}

supervise() {
    set -euo pipefail
    local job=$1 rundir=$2 logfile=$3 boot=$4 host=$5 strategy=$6 started code child heartbeat
    # Stay available to verify the session while the launcher handles TERM.
    trap ':' TERM
    started=$(sessionStart "$$")
    : > "$job/term-aware"
    if [[ $strategy == file ]]; then
        touch -- "$job/heartbeat"
    fi
    recordState active "$boot" "$$" "$started" "$strategy" "$host"
    exec 9>&-

    if [[ $strategy == file ]]; then
        # Give the payload its own process group, in this session, so the
        # supervisor can stop all of its groups and still acknowledge the request.
        set -m
        (runPayload) &
        child=$!
        heartbeat=$SECONDS
        while :; do
            if [[ -f $job/cancel ]]; then
                if stopSession "$$" "$started" yes; then
                    wait "$child" || :
                    exec 9>> "$job/lock"
                    flock -x 9
                    recordState canceled - "$(date +%s)"
                    return
                fi
            elif ! kill -0 "$child" 2>/dev/null; then
                exec 9>> "$job/lock"
                flock -x 9
                # Serialize completion against cancellation intent.
                if [[ ! -f $job/cancel ]]; then
                    break
                fi
                exec 9>&-
            fi
            if (( SECONDS - heartbeat >= 2 )); then
                # Keep supervising even if the shared filesystem temporarily
                # cannot be written. Pollers will treat the heartbeat as stale.
                touch -- "$job/heartbeat" || :
                heartbeat=$SECONDS
            fi
            sleep .2
        done
        code=0
        wait "$child" || code=$?
    else
        code=0
        (runPayload) || code=$?
        exec 9>> "$job/lock"
        flock -x 9
        if [[ -f $job/cancel ]]; then
            # Leave the verified leader alive if the signaling channel failed.
            exec 9>&-
            while :; do sleep 1; done
        fi
    fi
    if [[ $code == 0 ]]; then
        recordState completed "$code" "$(date +%s)"
    else
        recordState failed "$code" "$(date +%s)"
    fi
}

operation=$1
root=$2
id=$3
configured_strategy=$4
shift 4
job=$root/$id
boot=$(< /proc/sys/kernel/random/boot_id)
host=$(uname -n)

if [[ $operation == submit ]]; then
    mkdir -p -- "$root"
elif [[ ! -e $root ]]; then
    exit 3
fi
if [[ ! -d $root || ! -O $root || ! -r $root || ! -x $root ]]; then
    printf '%s\n' 'SSH job state directory must be accessible and owned by the login user' >&2
    exit 1
fi
mode=$(stat -Lc '%a' -- "$root")
if (( 8#$mode & 022 )); then
    printf '%s\n' 'SSH job state directory must not be writable by group or other users' >&2
    exit 1
fi
if [[ $operation == submit ]]; then
    mkdir -p -- "$job"
elif [[ ! -e $job ]]; then
    exit 3
fi
if [[ -L $job || ! -d $job || ! -O $job ]]; then
    printf '%s\n' 'Invalid SSH job directory' >&2
    exit 1
fi

if [[ $operation == submit ]]; then
    # Receive the full script before locking. A dropped or truncated upload
    # cannot publish a partial script or leave a job eligible to run it.
    incoming=$(mktemp -- "$job/.script-XXXXXXXX")
    trap 'rm -f -- "$incoming"' EXIT
    cat > "$incoming"
    if [[ $(wc -c < "$incoming") -ne $3 ]]; then
        printf '%s\n' 'Incomplete SSH job script' >&2
        exit 1
    fi
fi

exec 9>> "$job/lock"
flock -x -w 10 9
case $operation in
    submit)
        if [[ ! -f $job/state ]]; then
            if [[ ! -d $1 ]]; then
                printf '%s\n' 'SSH job working directory does not exist' >&2
                exit 1
            fi
            mv -fT -- "$incoming" "$job/script"
            # nohup protects the interval before setsid. Redirect every SSH
            # descriptor and let the supervisor inherit the locked descriptor.
            supervisor="$(declare -f sessionStart recordState liveSessionGroups signalSessionGroups stopSession runPayload supervise)"$'\nsupervise "$@"'
            nohup setsid /bin/bash -c "$supervisor" amsc-ssh-supervisor "$job" "$1" "$2" "$boot" "$host" "$configured_strategy" \
                </dev/null >> "$job/supervisor.log" 2>&1 &
            exec 9>&-
            exec 9>> "$job/lock"
            flock -x -w 10 9
            if [[ ! -f $job/state ]]; then
                printf '%s\n' 'SSH supervisor did not accept the job' >&2
                exit 1
            fi
        fi
        ;;
    lookup|status|cancel)
        [[ -f $job/state ]] || exit 3
        if [[ $operation == lookup ]]; then
            exit 0
        fi
        read -r state state_boot pid start strategy owner_host < "$job/state"
        if [[ $state == active ]]; then
            # Legacy job records contain only a PID and boot identity.
            strategy=${strategy:-pid}
            if [[ $state_boot != "$boot" &&
                  ( $owner_host == "$host" || ( -z $owner_host && $configured_strategy == pid ) ) ]]; then
                # Only the original host can establish that the job's boot ended.
                recordState failed - "$(date +%s)"
            elif [[ $strategy == file ]]; then
                if [[ $operation == cancel ]]; then
                    # A different login node can publish this intent. Release
                    # the lock so the original supervisor can acknowledge it.
                    if [[ ! -f $job/cancel ]]; then
                        : > "$job/cancel"
                    fi
                    exec 9>&-
                    for ((attempt=0; attempt<40; attempt++)); do
                        read -r state _ < "$job/state"
                        if [[ $state != active ]]; then
                            exit 0
                        fi
                        sleep .25
                    done
                    printf '%s\n' 'SSH supervisor has not acknowledged cancellation yet' >&2
                    exit 1
                fi
                last=$(stat -c %Y -- "$job/heartbeat" 2>/dev/null || :)
                if [[ ! $last =~ ^[0-9]+$ ]] || (( $(date +%s) - last > 30 )); then
                    printf 'Stale SSH supervisor heartbeat on %s; job state is unknown\n' "$owner_host" >&2
                    exit 4
                fi
            elif [[ $state_boot != "$boot" || ( -n $owner_host && $owner_host != "$host" ) ]]; then
                printf 'PID supervision requires the original SSH host (%s)\n' "${owner_host:-unknown}" >&2
                exit 1
            elif [[ $(sessionStart "$pid" 2>/dev/null || :) == "$start" ]]; then
                if [[ $operation == cancel ]]; then
                    : > "$job/cancel"
                    stopSession "$pid" "$start" no
                    recordState canceled - "$(date +%s)"
                fi
            else
                groups=$(liveSessionGroups "$pid")
                if [[ -n $groups ]]; then
                    printf '%s\n' 'SSH supervisor disappeared while its job session was active' >&2
                    exit 1
                fi
                if [[ -f $job/cancel ]]; then
                    recordState canceled - "$(date +%s)"
                else
                    recordState failed - "$(date +%s)"
                fi
            fi
        fi
        if [[ $operation == status ]]; then
            read -r state _ < "$job/state"
            if [[ $state == active ]]; then
                printf '%s\n' active
            else
                cat -- "$job/state"
            fi
        fi
        ;;
    *)
        exit 2
        ;;
esac

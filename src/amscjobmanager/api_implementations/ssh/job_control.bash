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

supervise() {
    set -eu
    local job=$1 rundir=$2 logfile=$3 boot=$4 started code
    # Stay available to verify the job session while the launcher handles TERM.
    trap ':' TERM
    started=$(sessionStart "$$")
    : > "$job/term-aware"
    recordState active "$boot" "$$" "$started"
    exec 9>&-

    # Open the sandboxed output exclusively and record pre-execution failures.
    code=1
    if (cd -- "$rundir" && set -o noclobber && exec /bin/bash "$job/script" > "$logfile" 2>&1); then
        code=0
    else
        code=$?
    fi

    exec 9>> "$job/lock"
    flock -x 9
    if [[ -f $job/cancel ]]; then
        # If a cancellation channel disconnects partway through, keep the
        # verified session leader alive for the next cancellation attempt.
        exec 9>&-
        while :; do sleep 1; done
    fi
    if [[ $code == 0 ]]; then
        recordState completed "$code" "$(date +%s)"
    else
        recordState failed "$code" "$(date +%s)"
    fi
}

# MPI launchers can place ranks in separate process groups in the job session.
# List all groups with live members, excluding empty and zombie-only groups.
liveSessionGroups() {
    ps -eo pgid=,sid=,stat= | awk -v sid="$1" '$2 == sid && $3 !~ /^Z/ && !seen[$1]++ {print $1}'
}

operation=$1
root=$2
id=$3
job=$root/$id
boot=$(< /proc/sys/kernel/random/boot_id)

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
    if [[ $(wc -c < "$incoming") -ne $6 ]]; then
        printf '%s\n' 'Incomplete SSH job script' >&2
        exit 1
    fi
fi

exec 9>> "$job/lock"
flock -x -w 10 9
case $operation in
    submit)
        if [[ ! -f $job/state ]]; then
            if [[ ! -d $4 ]]; then
                printf '%s\n' 'SSH job working directory does not exist' >&2
                exit 1
            fi
            mv -fT -- "$incoming" "$job/script"
            # nohup protects the interval before setsid. Redirect every SSH
            # descriptor and let the supervisor inherit the locked descriptor.
            supervisor="$(declare -f sessionStart recordState supervise)"$'\nsupervise "$@"'
            nohup setsid /bin/bash -c "$supervisor" amsc-ssh-supervisor "$job" "$4" "$5" "$boot" \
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
        read -r state state_boot pid start < "$job/state"
        if [[ $state == active ]]; then
            if [[ $state_boot == "$boot" && $(sessionStart "$pid" 2>/dev/null || :) == "$start" ]]; then
                if [[ $operation == cancel ]]; then
                    # Record intent first. If this channel drops after the signal,
                    # the next observation can finish recording the cancellation.
                    : > "$job/cancel"
                    if [[ -f $job/term-aware ]]; then
                        kill -TERM -- "-$pid" || :
                        sleep 1
                    fi
                    groups=$(liveSessionGroups "$pid")
                    if [[ -n $groups && $(sessionStart "$pid" 2>/dev/null || :) != "$start" ]]; then
                        printf '%s\n' 'SSH supervisor disappeared while its job session was active' >&2
                        exit 1
                    fi
                    while read -r group; do
                        if [[ -n $group && $group != "$pid" ]]; then
                            kill -KILL -- "-$group" || :
                        fi
                    done <<< "$groups"
                    kill -KILL -- "-$pid" || :
                    for ((attempt=0; attempt<50; attempt++)); do
                        groups=$(liveSessionGroups "$pid")
                        if [[ -z $groups ]]; then
                            break
                        fi
                        sleep .1
                    done
                    if [[ -n $groups ]]; then
                        printf '%s\n' 'SSH job session is still running after cancellation' >&2
                        exit 1
                    fi
                    recordState canceled - "$(date +%s)"
                fi
            else
                if [[ $state_boot == "$boot" ]]; then
                    groups=$(liveSessionGroups "$pid")
                    if [[ -n $groups ]]; then
                        printf '%s\n' 'SSH supervisor disappeared while its job session was active' >&2
                        exit 1
                    fi
                fi
                if [[ -f $job/cancel ]]; then
                    recordState canceled - "$(date +%s)"
                else
                    recordState failed - "$(date +%s)"
                fi
            fi
        fi
        if [[ $operation == status ]]; then
            cat -- "$job/state"
        fi
        ;;
    *)
        exit 2
        ;;
esac

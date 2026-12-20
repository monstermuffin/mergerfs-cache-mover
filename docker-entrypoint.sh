#!/bin/bash
run_cache_mover() {
    python /app/cache-mover.py --console-log
}

SCHEDULE_FROM_CONFIG=$(python3 -c "
import yaml
try:
    with open('/app/config.yml', 'r') as f:
        config = yaml.safe_load(f)
        print(config.get('Settings', {}).get('SCHEDULE', '0 3 * * *'))
except:
    print('0 3 * * *')
")

SCHEDULE=${SCHEDULE:-$SCHEDULE_FROM_CONFIG}

# Preserve the JSON value through cron without PAM's environment-file parsing.
(
    umask 077
    printf 'export PATH=%q\n' "$PATH"
    if [[ -v POST_MOVE_COMMAND ]]; then
        printf 'export POST_MOVE_COMMAND=%q\n' "$POST_MOVE_COMMAND"
    fi
) > /run/cache-mover-hook.env
( unset POST_MOVE_COMMAND; printenv | grep -v "no_proxy" ) > /etc/environment

echo "$SCHEDULE BASH_ENV=/run/cache-mover-hook.env /bin/bash -c 'exec /usr/local/bin/python /app/cache-mover.py --console-log' >> /proc/1/fd/1 2>&1" > /etc/cron.d/cache-mover
echo "" >> /etc/cron.d/cache-mover
chmod 0644 /etc/cron.d/cache-mover

crontab /etc/cron.d/cache-mover

run_cache_mover
cron -f &
tail -f /var/log/cache-mover.log

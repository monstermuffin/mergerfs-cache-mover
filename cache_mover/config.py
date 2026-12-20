import os
import copy
import json
import yaml
import logging
import math

SECONDS_PER_DAY = 86400

HARDCODED_EXCLUSIONS = [
    'snapraid',
    '.snapraid',
    '.content',
    '.snapshots',
    '.snapshot'
]

DEFAULT_CONFIG = {
    'Paths': {
        'LOG_PATH': '/var/log/cache-mover.log'
    },
    'Settings': {
        'AUTO_UPDATE': False,
        'THRESHOLD_PERCENTAGE': 70,
        'TARGET_PERCENTAGE': 25,
        'AGE_THRESHOLD_DAYS': 0,
        'MAX_WORKERS': 8,
        'MAX_LOG_SIZE_MB': 100,
        'BACKUP_COUNT': 1,
        'UPDATE_BRANCH': 'main',
        'EXCLUDED_DIRS': HARDCODED_EXCLUSIONS,
        'SCHEDULE': '0 3 * * *',
        'NOTIFICATIONS_ENABLED': False,
        'NOTIFICATION_URLS': [],
        'NOTIFY_THRESHOLD': False,
        'INSTANCE_ID': None,
        'LOG_LEVEL': 'INFO',
        'KEEP_EMPTY_DIRS': False,
        'SKIP_HARDLINKED_FILES': False,
        'MOVE_ORDER': 'walk',
        'POST_MOVE_COMMAND': [],
    }
}

MOVE_ORDERS = ('walk', 'oldest')

def _parse_bool(value):
    return str(value).lower() == 'true'

def _parse_excluded_dirs(value):
    dirs = [y.strip() for y in value.split(',')] if value else []
    return list(set(HARDCODED_EXCLUSIONS + dirs))

def get_script_dir():
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def load_config(config_path=None):
    config = copy.deepcopy(DEFAULT_CONFIG)
    
    if config_path:
        if not os.path.exists(config_path):
            raise ValueError(f"Configuration file not found: {config_path}")
        final_config_path = config_path
    else:
        script_dir = get_script_dir()
        final_config_path = os.path.join(script_dir, 'config.yml')
    
    if os.path.exists(final_config_path):
        with open(final_config_path, 'r') as config_file:
            file_config = yaml.safe_load(config_file)
            config['Paths'].update(file_config.get('Paths', {}))
            
            user_exclusions = file_config.get('Settings', {}).get('EXCLUDED_DIRS', [])
            if isinstance(user_exclusions, str):
                user_exclusions = [x.strip() for x in user_exclusions.split(',')]
            elif not isinstance(user_exclusions, list):
                user_exclusions = [str(user_exclusions)] if user_exclusions else []
            
            combined_exclusions = list(set(HARDCODED_EXCLUSIONS + user_exclusions))
            
            settings_update = file_config.get('Settings', {})
            settings_update['EXCLUDED_DIRS'] = combined_exclusions
            
            if 'LOG_LEVEL' in settings_update:
                settings_update['LOG_LEVEL'] = str(settings_update['LOG_LEVEL']).strip().upper()
            
            config['Settings'].update(settings_update)

    env_mappings = {
        'CACHE_PATH': ('Paths', 'CACHE_PATH'),
        'BACKING_PATH': ('Paths', 'BACKING_PATH'),
        'LOG_PATH': ('Paths', 'LOG_PATH'),
        'THRESHOLD_PERCENTAGE': ('Settings', 'THRESHOLD_PERCENTAGE', float),
        'TARGET_PERCENTAGE': ('Settings', 'TARGET_PERCENTAGE', float),
        'AGE_THRESHOLD_DAYS': ('Settings', 'AGE_THRESHOLD_DAYS', str),
        'MAX_WORKERS': ('Settings', 'MAX_WORKERS', int),
        'MAX_LOG_SIZE_MB': ('Settings', 'MAX_LOG_SIZE_MB', int),
        'BACKUP_COUNT': ('Settings', 'BACKUP_COUNT', int),
        'UPDATE_BRANCH': ('Settings', 'UPDATE_BRANCH', str),
        'EXCLUDED_DIRS': ('Settings', 'EXCLUDED_DIRS', _parse_excluded_dirs),
        'SCHEDULE': ('Settings', 'SCHEDULE', str),
        'NOTIFICATIONS_ENABLED': ('Settings', 'NOTIFICATIONS_ENABLED', _parse_bool),
        'NOTIFICATION_URLS': ('Settings', 'NOTIFICATION_URLS', lambda x: x.split(',')),
        'NOTIFY_THRESHOLD': ('Settings', 'NOTIFY_THRESHOLD', _parse_bool),
        'INSTANCE_ID': ('Settings', 'INSTANCE_ID', str),
        'LOG_LEVEL': ('Settings', 'LOG_LEVEL', str),
        'KEEP_EMPTY_DIRS': ('Settings', 'KEEP_EMPTY_DIRS', _parse_bool),
        'SKIP_HARDLINKED_FILES': ('Settings', 'SKIP_HARDLINKED_FILES', _parse_bool),
        'MOVE_ORDER': ('Settings', 'MOVE_ORDER', str),
    }

    for env_var, (section, key, *convert) in env_mappings.items():
        env_value = os.environ.get(env_var)
        if env_value is not None:
            if convert:
                env_value = convert[0](env_value)
            config[section][key] = env_value

    command = config['Settings']['POST_MOVE_COMMAND']
    command_env = os.environ.get('POST_MOVE_COMMAND')
    if command_env is not None:
        try:
            command = json.loads(command_env) if command_env.strip() else []
        except ValueError as e:
            raise ValueError("POST_MOVE_COMMAND environment variable must be a JSON array") from e

    if (not isinstance(command, list)
            or any(not isinstance(arg, str) or '\0' in arg for arg in command)
            or (command and not command[0].strip())):
        raise ValueError("POST_MOVE_COMMAND must be a list of strings with a non-empty executable, or []")
    config['Settings']['POST_MOVE_COMMAND'] = command

    if os.environ.get('DOCKER_CONTAINER'):
        config['Settings']['AUTO_UPDATE'] = False
        config['Settings']['MAX_LOG_SIZE_MB'] = 100
        config['Settings']['BACKUP_COUNT'] = 1

    move_order = str(config['Settings']['MOVE_ORDER'] or '').strip().lower() or 'walk'
    if move_order not in MOVE_ORDERS:
        raise ValueError(f"MOVE_ORDER must be one of {', '.join(MOVE_ORDERS)}, not '{move_order}'")
    config['Settings']['MOVE_ORDER'] = move_order

    age = config['Settings']['AGE_THRESHOLD_DAYS']
    age_error = "AGE_THRESHOLD_DAYS must be a finite, non-negative number of days"
    try:
        age_days = float(str(age))
    except ValueError:
        raise ValueError(age_error) from None
    if age_days < 0 or not math.isfinite(age_days * SECONDS_PER_DAY):
        raise ValueError(age_error)
    config['Settings']['AGE_THRESHOLD_DAYS'] = age_days

    required_paths = ['CACHE_PATH', 'BACKING_PATH']
    missing_paths = [path for path in required_paths 
                    if not config['Paths'].get(path)]
    
    if missing_paths:
        raise ValueError(f"Required paths not configured: {', '.join(missing_paths)}. "
                        f"Please set via config.yml or environment variables.")

    threshold = config['Settings']['THRESHOLD_PERCENTAGE']
    target = config['Settings']['TARGET_PERCENTAGE']
    
    if threshold == 0 and target == 0:
        config['Settings']['EMPTY_CACHE_MODE'] = True
    elif threshold <= target:
        raise ValueError("THRESHOLD_PERCENTAGE must be greater than TARGET_PERCENTAGE (or both must be 0 to empty cache completely)")

    return config

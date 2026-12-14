"""Helpers for reading the base topology from YDB cluster YAML."""

import os

import yaml

from ydb.tools.cfg.config_yaml import load


def yaml_has_bridge_piles(path):
    if not path or not os.path.isfile(path):
        return False
    try:
        with open(path, 'rb') as stream:
            doc = load(stream)
    except (OSError, IOError, yaml.YAMLError):
        return False
    if not isinstance(doc, dict):
        return False
    config = doc.get('config') or {}
    bridge = config.get('bridge_config') if isinstance(config, dict) else None
    piles = bridge.get('piles') if isinstance(bridge, dict) else None
    return isinstance(piles, list) and len(piles) >= 2

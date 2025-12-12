"""Configuration management."""

import yaml
import os
from typing import Dict, Any
from pathlib import Path


class Config:
    """Configuration loader and manager."""
    
    def __init__(self, config_path: str = None):
        """Initialize configuration from YAML file."""
        if config_path is None:
            config_path = os.getenv("CONFIG_PATH", "config/dev.yaml")
        
        self.config_path = Path(config_path)
        if not self.config_path.exists():
            raise FileNotFoundError(f"Config file not found: {config_path}")
        
        with open(self.config_path, 'r') as f:
            self._config = yaml.safe_load(f)
    
    def get(self, key: str, default: Any = None) -> Any:
        """Get configuration value by dot-separated key."""
        keys = key.split('.')
        value = self._config
        for k in keys:
            if isinstance(value, dict):
                value = value.get(k)
                if value is None:
                    return default
            else:
                return default
        return value
    
    def get_section(self, section: str) -> Dict[str, Any]:
        """Get entire configuration section."""
        return self._config.get(section, {})
    
    @property
    def kafka(self) -> Dict[str, Any]:
        """Kafka configuration."""
        return self.get_section('kafka')
    
    @property
    def spark(self) -> Dict[str, Any]:
        """Spark configuration."""
        return self.get_section('spark')
    
    @property
    def processing(self) -> Dict[str, Any]:
        """Processing configuration."""
        return self.get_section('processing')
    
    @property
    def enrichment(self) -> Dict[str, Any]:
        """Enrichment configuration."""
        return self.get_section('enrichment')
    
    @property
    def ml(self) -> Dict[str, Any]:
        """ML configuration."""
        return self.get_section('ml')
    
    @property
    def sinks(self) -> Dict[str, Any]:
        """Sinks configuration."""
        return self.get_section('sinks')
    
    @property
    def observability(self) -> Dict[str, Any]:
        """Observability configuration."""
        return self.get_section('observability')


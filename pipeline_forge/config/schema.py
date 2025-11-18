"""JSON schema definitions for pipeline configuration validation."""

# Core pipeline configuration schema
PIPELINE_SCHEMA = {
    "$schema": "http://json-schema.org/draft-07/schema#",
    "type": "object",
    "required": ["name", "version", "tasks"],
    "properties": {
        "name": {
            "type": "string",
            "pattern": "^[a-zA-Z][a-zA-Z0-9_-]*$",
            "minLength": 1,
            "maxLength": 100
        },
        "version": {
            "type": "string",
            "pattern": "^[0-9]+\\.[0-9]+\\.[0-9]+$"
        },
        "description": {
            "type": "string",
            "maxLength": 500
        },
        "settings": {
            "type": "object",
            "properties": {
                "max_parallel_tasks": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 100
                },
                "timeout_seconds": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 86400
                },
                "retry_policy": {
                    "type": "object",
                    "properties": {
                        "max_attempts": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": 10
                        },
                        "base_delay_seconds": {
                            "type": "number",
                            "minimum": 0.1,
                            "maximum": 60
                        },
                        "max_delay_seconds": {
                            "type": "number",
                            "minimum": 1,
                            "maximum": 3600
                        },
                        "backoff_multiplier": {
                            "type": "number",
                            "minimum": 1,
                            "maximum": 10
                        }
                    },
                    "additionalProperties": False
                },
                "circuit_breaker": {
                    "type": "object",
                    "properties": {
                        "failure_threshold": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": 100
                        },
                        "recovery_timeout_seconds": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": 3600
                        },
                        "half_open_max_calls": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": 50
                        }
                    },
                    "additionalProperties": False
                }
            },
            "additionalProperties": False
        },
        "tasks": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "required": ["name", "type"],
                "properties": {
                    "name": {
                        "type": "string",
                        "pattern": "^[a-zA-Z][a-zA-Z0-9_-]*$",
                        "minLength": 1,
                        "maxLength": 100
                    },
                    "type": {
                        "type": "string",
                        "enum": ["command", "script", "plugin", "http", "sql"]
                    },
                    "description": {
                        "type": "string",
                        "maxLength": 200
                    },
                    "depends_on": {
                        "type": "array",
                        "items": {
                            "type": "string"
                        },
                        "uniqueItems": True
                    },
                    "config": {
                        "type": "object"
                    },
                    "timeout_seconds": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 86400
                    },
                    "retry_attempts": {
                        "type": "integer",
                        "minimum": 0,
                        "maximum": 10
                    },
                    "enabled": {
                        "type": "boolean"
                    },
                    "tags": {
                        "type": "array",
                        "items": {
                            "type": "string",
                            "pattern": "^[a-zA-Z][a-zA-Z0-9_-]*$"
                        },
                        "uniqueItems": True
                    }
                },
                "additionalProperties": False
            }
        },
        "variables": {
            "type": "object",
            "patternProperties": {
                "^[a-zA-Z][a-zA-Z0-9_]*$": {
                    "oneOf": [
                        {"type": "string"},
                        {"type": "number"},
                        {"type": "boolean"}
                    ]
                }
            },
            "additionalProperties": False
        }
    },
    "additionalProperties": False
}

# Task-specific schemas for different task types
TASK_SCHEMAS = {
    "command": {
        "type": "object",
        "required": ["command"],
        "properties": {
            "command": {"type": "string", "minLength": 1},
            "working_directory": {"type": "string"},
            "environment": {
                "type": "object",
                "patternProperties": {
                    "^[a-zA-Z_][a-zA-Z0-9_]*$": {"type": "string"}
                }
            }
        },
        "additionalProperties": False
    },
    "script": {
        "type": "object",
        "required": ["script_path"],
        "properties": {
            "script_path": {"type": "string", "minLength": 1},
            "interpreter": {"type": "string"},
            "arguments": {
                "type": "array",
                "items": {"type": "string"}
            }
        },
        "additionalProperties": False
    },
    "plugin": {
        "type": "object",
        "required": ["plugin_name"],
        "properties": {
            "plugin_name": {"type": "string", "minLength": 1},
            "parameters": {"type": "object"}
        },
        "additionalProperties": False
    }
}

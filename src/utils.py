"""
Utility functions for data loading and event generation.
"""
import json
import random
import uuid
import os
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Any


def get_project_root() -> Path:
    """
    Get the project root directory.
    
    Returns:
        Path object pointing to the project root
    """
    # Get the directory of this file (src/)
    current_file = Path(__file__).resolve()
    # Go up one level to get project root
    return current_file.parent.parent


def load_json_file(file_path: str) -> List[Dict[str, Any]]:
    """
    Load JSON data from a file.
    Supports both absolute paths and paths relative to project root.
    
    Args:
        file_path: Path to the JSON file (relative to project root or absolute)
        
    Returns:
        List of dictionaries containing the JSON data
        
    Raises:
        FileNotFoundError: If the file doesn't exist
        json.JSONDecodeError: If the file contains invalid JSON
    """
    # If path is absolute, use it directly
    if os.path.isabs(file_path):
        full_path = Path(file_path)
    else:
        # Otherwise, resolve relative to project root
        full_path = get_project_root() / file_path
    
    try:
        with open(full_path, 'r', encoding='utf-8') as f:
            return json.load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"File not found: {full_path}")
    except json.JSONDecodeError as e:
        raise json.JSONDecodeError(f"Invalid JSON in {full_path}: {e}")


def generate_event_id() -> str:
    """Generate a unique event ID."""
    return str(uuid.uuid4())


def get_current_timestamp() -> str:
    """Get current timestamp in ISO format."""
    return datetime.utcnow().isoformat() + 'Z'


def select_random_user(users: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Select a random user from the users list."""
    return random.choice(users)


def select_random_product(products: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Select a random product from the products list."""
    return random.choice(products)


def generate_event_type() -> str:
    """
    Generate a random event type with weighted probabilities.
    
    Returns:
        Event type: 'view', 'add_to_cart', or 'remove_from_cart'
    """
    # Weighted probabilities: views are more common
    weights = [0.6, 0.3, 0.1]  # view, add_to_cart, remove_from_cart
    event_types = ['view', 'add_to_cart', 'remove_from_cart']
    return random.choices(event_types, weights=weights)[0]


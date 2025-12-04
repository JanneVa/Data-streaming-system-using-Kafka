#!/usr/bin/env python3
"""
Script to run multiple producer instances concurrently.
Demonstrates concurrent data streams from multiple products.
"""
import subprocess
import sys
import time
import os
from pathlib import Path

# Add src directory to path
sys.path.insert(0, str(Path(__file__).parent / 'src'))


def run_producers(num_producers: int = 3):
    """
    Run multiple producer instances concurrently.
    
    Args:
        num_producers: Number of producer instances to run
    """
    processes = []
    
    print(f" Starting {num_producers} producer instances...\n")
    
    try:
        # Start multiple producer processes
        for i in range(num_producers):
            print(f"Starting producer {i+1}/{num_producers}...")
            process = subprocess.Popen(
                [sys.executable, 'src/producer.py'],
                cwd=Path(__file__).parent,
                # Don't pipe output so users can see producer logs
                stdout=None,
                stderr=None
            )
            processes.append(process)
            time.sleep(0.5)  # Small delay between starts
        
        print(f"\n✓ {num_producers} producers running concurrently")
        print("Press Ctrl+C to stop all producers\n")
        
        # Wait for all processes
        for process in processes:
            process.wait()
            
    except KeyboardInterrupt:
        print("\n\n Stopping all producers...")
        for process in processes:
            process.terminate()
            process.wait()
        print("✓ All producers stopped")


if __name__ == '__main__':
    num_producers = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    run_producers(num_producers)


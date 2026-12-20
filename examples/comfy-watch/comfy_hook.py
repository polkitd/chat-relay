#!/usr/bin/env python3
"""Example comfy-hook: pass all args through to comfy_fetch.py."""
import os, subprocess, sys
TOOLS = os.path.dirname(os.path.abspath(__file__))
if __name__ == "__main__":
    sys.exit(subprocess.run([sys.executable, os.path.join(TOOLS, "comfy_fetch.py"), *sys.argv[1:]]).returncode)

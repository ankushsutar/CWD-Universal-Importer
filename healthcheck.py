#!/usr/bin/env python3
"""CLI entry point for CWD Universal Importer health check."""
import sys
from cwd_importer.healthcheck import main

if __name__ == '__main__':
    sys.exit(main())

"""Compatibility import for the SPOOF backend."""

import sys

from .api_implementations import spoof

sys.modules[__name__] = spoof

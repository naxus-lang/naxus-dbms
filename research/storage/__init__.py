"""Output for storage experiments and their isolated regression controls."""
import os
from pathlib import Path


def trial_output(root, name):
    return Path(os.environ.get("NX_DBMS_TEST_OUT", root/"out"))/name

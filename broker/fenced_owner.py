"""Experimental dedicated runtime owner; not wired into the live launchers.

The parent must reserve a generation using the same trusted fence. The owner
claims it before starting the command, then remains alive for the child. All
normal descendants inherit its kill-on-close job. Alternate launch mechanisms,
receipt integrity and backend identity still need independent qualification.
"""
import argparse
import subprocess
import sys
from pathlib import Path

from generation_fence import GenerationFence


def run(lock, state, admission, generation, command):
    if not command:
        raise ValueError("owner command is required")
    fence = GenerationFence(Path(lock), Path(state), Path(admission))
    job = fence.claim_current(generation)
    # This dedicated process owns the job handle until its exit. Explicitly
    # closing the last handle while it is a member would terminate this owner.
    child = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                             creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    return child.wait()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lock", required=True)
    parser.add_argument("--state", required=True)
    parser.add_argument("--admission", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    return run(args.lock, args.state, args.admission, args.generation, command)


if __name__ == "__main__":
    sys.exit(main())

import ctypes
import sys

if sys.platform.startswith("linux"):
    # PR_SET_DUMPABLE(0) before the imports: until then a process of the agent's uid can read this environ.
    ctypes.CDLL(None).prctl(4, 0, 0, 0, 0)

from .daemon import main  # noqa: E402

sys.exit(main(sys.argv[1:]))

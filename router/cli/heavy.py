import os
import runpy
import sys

if __name__ == "__main__":
    sys.dont_write_bytecode = True
    sys.pycache_prefix = None
    router = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
    sys.path[0] = router
    alias = None
    if sys.argv[1:2] and sys.argv[1] in ("heavy", "pw", "browser"):
        alias = sys.argv.pop(1)
    runpy.run_path(os.path.join(router, "heavy.py"), init_globals={"_CLI_ALIAS": alias}, run_name="__main__")

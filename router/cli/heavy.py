import os
import sys

if __name__ == "__main__":
    sys.dont_write_bytecode = True
    sys.pycache_prefix = None
    sys.path[0] = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
    sys.argv[:] = sys.argv[1:]

    if sys.argv[1:] == ["--version"]:
        from heavy_version import version_line

        print(version_line())
        sys.exit(0)

    import heavy

    sys.exit(heavy.cli())

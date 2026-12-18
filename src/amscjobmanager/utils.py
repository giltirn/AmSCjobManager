from datetime import datetime, timezone
import re

#Default user comms methods
def cmdlinePrint(*args, **kwargs):
    print(*args, **kwargs)
def cmdlineInput(query):
    """Ask query (str) through the user hook; return the response string.

    Import locally because logging uses this module's default print sink.
    """
    from .logging import wfapiUserQuery

    return wfapiUserQuery('', query + ' : ')

input_func = cmdlineInput

def userInput(query):
    """Make a query to the user and return their response"""
    global input_func
    return input_func(query)

def queryYesNo(query: str, body="")->bool:
    result = ""
    while(result not in ["y","n"]):
        if result == "":
            result = userInput(query + " [y/n]" + body)
        else:        
            result = userInput(f"You must answer with either 'y' or 'n'. {query}{body}")            
    return True if result == "y" else False


def parseStatOutput(output: str) -> dict:
    """Normalize a GNU stat report into the shared filesystem metadata dictionary.

    output is the native stat text. Return type, size in bytes, octal permissions,
    user, group, and last_modified as a UTC ISO 8601 string.
    """
    # Extract only metadata also available through Globus; keep native output
    # available explicitly rather than inventing fields absent from either API.
    size = re.search(r"Size:\s*(\d+).*?IO Block:\s*\d+\s+([^\n]+)", output, re.IGNORECASE)
    mode = re.search(r"Access:\s*\(([0-7]+)/", output)
    owners = re.search(r"Uid:\s*\(\s*\d+/\s*([^)]*)\)\s+Gid:\s*\(\s*\d+/\s*([^)]*)\)", output)
    modified = re.search(r"^Modify:\s*(.+)$", output, re.MULTILINE)
    if not all((size, mode, owners, modified)):
        raise ValueError("Unrecognized native stat output; use raw=True to inspect it")
    kind = size[2].strip()
    kinds = {"directory": "dir", "regular file": "file", "regular empty file": "file",
             "symbolic link": "link", "character special file": "chr",
             "block special file": "blk", "fifo": "pipe", "socket": "other"}
    return {
        "type": kinds.get(kind, "other"),
        "size": int(size[1]),
        "permissions": mode[1].zfill(4),
        "user": owners[1].strip(),
        "group": owners[2].strip(),
        "last_modified": datetime.fromisoformat(modified[1].strip()).astimezone(timezone.utc).isoformat(),
    }

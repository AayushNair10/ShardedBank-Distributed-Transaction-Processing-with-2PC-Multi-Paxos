# csv_parse.py (corrected for your CSV format)
import csv
import re

def parse_live_nodes(field: str):
    if not field:
        return []

    field = field.strip()
    if not field.startswith("["):
        return []

    inside = field.strip("[]")
    parts = inside.split(",")
    nodes = []
    for p in parts:
        p = p.strip()
        if p.startswith("n"):
            try:
                nodes.append(int(p[1:]))
            except:
                pass
    return nodes


def parse_transaction_field(raw: str):
    raw = raw.strip()

    # ----- FAIL -----
    fail_match = re.match(r"F\s*\(\s*n(\d+)\s*\)", raw, re.IGNORECASE)
    if fail_match:
        node = int(fail_match.group(1))
        return {"type": "fail", "node": node}

    # ----- RECOVER -----
    rec_match = re.match(r"R\s*\(\s*n(\d+)\s*\)", raw, re.IGNORECASE)
    if rec_match:
        node = int(rec_match.group(1))
        return {"type": "recover", "node": node}

    # ----- TRANSFER or READ -----
    tup = re.match(r"\(\s*([0-9]+)\s*(,\s*([0-9]+)\s*,\s*([0-9]+)\s*)?\)", raw)
    if tup:
        # READ format: (x)
        if tup.group(2) is None:
            key = int(tup.group(1))
            return {"type": "read", "key": key}

        # TRANSFER format: (from, to, amt)
        f = int(tup.group(1))
        t = int(tup.group(3))
        amt = int(tup.group(4))
        return {"type": "transfer", "from": f, "to": t, "amt": amt}

    # Unknown / empty row
    return None


def parse_file(path: str):
    """
    Parse CSV where:
    - First row of each set has Set Number and Live Nodes
    - Subsequent rows in same set have empty Set Number and Live Nodes
    """
    sets = []
    current_set = None

    with open(path, "r") as f:
        reader = csv.reader(f, delimiter=",")
        header_skipped = False

        for row in reader:
            # skip header
            if not header_skipped:
                header_skipped = True
                continue

            # Handle rows with different lengths
            if len(row) == 0:
                continue
            
            # Pad row to ensure we have 3 columns
            while len(row) < 3:
                row.append("")
            
            set_num_raw = row[0].strip()
            cmd_raw = row[1].strip()
            live_raw = row[2].strip()

            # Start of a new set? (Set Number column is not empty)
            if set_num_raw != "":
                # Push existing set to list
                if current_set:
                    sets.append(current_set)

                # Create a new set
                set_number = int(set_num_raw)
                live_nodes = parse_live_nodes(live_raw)

                current_set = {
                    "set_number": set_number,
                    "commands": [],
                    "live_nodes": live_nodes,
                }

            # Parse command (if not empty)
            # Command belongs to current_set even if Set Number is empty
            if cmd_raw and current_set:
                cmd = parse_transaction_field(cmd_raw)
                if cmd:
                    current_set["commands"].append(cmd)

        # append last set if exists
        if current_set:
            sets.append(current_set)

    return sets
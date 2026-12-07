"""Structure of the raw capture file (india_post_all.txt).

The file is line oriented. Only a few line shapes matter:

    -2:{"state_name":"Goa",[            opens a state
    -1:{"district_name":"NORTH GOA",[   opens a district (inside a state)
    0:{...}                             framework line from the raw response (ignored)
    1:{"data":[...],"success":...}      the raw response payload with the office records
    3:{"api_error":"..."}               optional: the district came back empty or with an error
    ]}                                  closes the open district, or the open state if no district is open

The payload lines can be many MB long, so this module only ever looks at the start of a
line (its "head"). The Spark job sends the heads to the driver, runs `assign_blocks` there,
and joins the result back to the full lines on the cluster.

Nothing here guesses: a block that is never closed is reported as `unclosed`, and lines
that sit outside any district are reported as structure issues.
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Iterable

# How many characters of each line the driver needs to see.
HEAD_CHARS = 4096

STATE_RE = re.compile(r'^-2:\{"state_name":(".*"),\[$')
DISTRICT_RE = re.compile(r'^-1:\{"district_name":(".*"),\[$')
API_ERROR_RE = re.compile(r'^3:\{"api_error":(".*")\}$')
CLOSE_LINE = "]}"
# Any other "<hex id>:" line inside a district is part of the raw response.
RESPONSE_RE = re.compile(r"^[0-9a-fA-F]+:")

# District block statuses
OK = "ok"                      # closed, payload found, no api_error
API_ERROR = "api_error"        # closed, has a 3: line (rows that were returned are still loaded)
NO_PAYLOAD = "no_payload"      # closed, but no response lines and no api_error
UNCLOSED = "unclosed"          # never closed: truncated file or a new block started; rows NOT loaded
# Rows that are not a district block
STRUCTURE_ISSUE = "structure_issue"


@dataclass
class DistrictBlock:
    block_seq: int
    state_name: str | None
    district_name: str | None
    start_line: int
    end_line: int | None = None
    closed: bool = False
    api_errors: list[str] = field(default_factory=list)
    response_lines: list[int] = field(default_factory=list)
    unrecognized_lines: int = 0
    note: str | None = None

    @property
    def status(self) -> str:
        if not self.closed:
            return UNCLOSED
        if self.api_errors:
            return API_ERROR
        if not self.response_lines:
            return NO_PAYLOAD
        return OK


@dataclass
class StructureIssue:
    line_no: int
    kind: str
    detail: str
    state_name: str | None = None


@dataclass
class FileStructure:
    blocks: list[DistrictBlock]
    issues: list[StructureIssue]
    states_seen: int

    def response_line_map(self, closed_only: bool = True) -> list[tuple[int, int]]:
        """(line_no, block_seq) for every response line, by default only for closed blocks."""
        return [
            (ln, b.block_seq)
            for b in self.blocks
            if b.closed or not closed_only
            for ln in b.response_lines
        ]


def _name(raw_json_string: str) -> str:
    """Decode the quoted name exactly as written (no trimming or case changes)."""
    return json.loads(raw_json_string)


def assign_blocks(lines: Iterable[tuple[int, str]]) -> FileStructure:
    """Walk (line_no, head) pairs in file order and work out the state/district blocks.

    `head` is the start of the line (it may be cut at HEAD_CHARS); a trailing '\\r' is ignored.
    """
    blocks: list[DistrictBlock] = []
    issues: list[StructureIssue] = []
    state: str | None = None
    state_line: int | None = None
    state_open = False
    district: DistrictBlock | None = None
    states_seen = 0
    last_line = 0

    def end_district(line_no: int, closed: bool, note: str | None = None) -> None:
        nonlocal district
        if district is None:
            return
        district.closed = closed
        district.end_line = line_no
        if note:
            district.note = note
        district = None

    for line_no, head in lines:
        last_line = line_no
        line = head.rstrip("\r\n").lstrip("\ufeff")
        stripped = line.strip()
        if not stripped:
            continue

        m = STATE_RE.match(stripped)
        if m:
            if district is not None:
                end_district(line_no - 1, False, f"a new state started at line {line_no} before this district was closed")
            if state_open:
                issues.append(StructureIssue(state_line or line_no, "unclosed_state",
                                             f"state opened at line {state_line} was never closed", state))
            state, state_line, state_open = _name(m.group(1)), line_no, True
            states_seen += 1
            continue

        m = DISTRICT_RE.match(stripped)
        if m:
            if district is not None:
                end_district(line_no - 1, False, f"a new district started at line {line_no} before this one was closed")
            if not state_open:
                issues.append(StructureIssue(line_no, "district_outside_state",
                                             "district opened while no state was open; state_name left empty"))
            district = DistrictBlock(len(blocks) + 1, state if state_open else None, _name(m.group(1)), line_no)
            blocks.append(district)
            continue

        if stripped == CLOSE_LINE:
            if district is not None:
                end_district(line_no, True)
            elif state_open:
                state_open = False
            else:
                issues.append(StructureIssue(line_no, "stray_close", "]} with nothing open"))
            continue

        m = API_ERROR_RE.match(stripped)
        if m and district is not None:
            district.api_errors.append(_name(m.group(1)))
            continue

        if RESPONSE_RE.match(stripped):
            if district is not None:
                district.response_lines.append(line_no)
            else:
                issues.append(StructureIssue(line_no, "line_outside_district",
                                             f"response line outside a district: {stripped[:80]}",
                                             state if state_open else None))
            continue

        if district is not None:
            district.unrecognized_lines += 1
        else:
            issues.append(StructureIssue(line_no, "unrecognized_line", stripped[:120],
                                         state if state_open else None))

    if district is not None:
        end_district(last_line, False, "file ended before this district was closed")
    if state_open:
        issues.append(StructureIssue(state_line or 0, "unclosed_state",
                                     f"file ended before the state opened at line {state_line} was closed", state))

    return FileStructure(blocks=blocks, issues=issues, states_seen=states_seen)

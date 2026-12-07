from pincode_pipeline import raw_format as rf


def run(text):
    return rf.assign_blocks(enumerate(text.strip("\n").split("\n"), start=1))


def test_well_formed_file():
    s = run('''
-2:{"state_name":"Goa",[
-1:{"district_name":"NORTH GOA",[
0:{"a":"$@1"}
1:{"data":[{"office_id":1}],"success":true}
]}
-1:{"district_name":"ALTO-PORVORIM",[
0:{"a":"$@1"}
1:{"data":[],"success":true}
3:{"api_error":"Error: not found"}
]}
]}
''')
    assert s.states_seen == 1
    assert [b.status for b in s.blocks] == [rf.OK, rf.API_ERROR]
    assert s.blocks[0].response_lines == [3, 4]
    assert s.blocks[1].api_errors == ["Error: not found"]
    assert (s.blocks[0].start_line, s.blocks[0].end_line) == (2, 5)
    assert s.issues == []
    assert s.response_line_map() == [(3, 1), (4, 1), (7, 2), (8, 2)]


def test_names_kept_exactly():
    s = run('''
-2:{"state_name":"Tamil \\"Nadu\\"",[
-1:{"district_name":"North Goa ",[
]}
]}
''')
    assert s.blocks[0].state_name == 'Tamil "Nadu"'
    assert s.blocks[0].district_name == "North Goa "
    assert s.blocks[0].status == rf.NO_PAYLOAD


def test_truncated_file_is_flagged_not_guessed():
    s = run('''
-2:{"state_name":"Kerala",[
-1:{"district_name":"KOLLAM",[
0:{"a":"$@1"}
1:{"data":[{"office_id":1}]}
''')
    assert s.blocks[0].status == rf.UNCLOSED
    assert s.blocks[0].end_line == 4
    assert s.response_line_map() == []                 # nothing from it is loaded
    assert s.response_line_map(closed_only=False) == [(3, 1), (4, 1)]
    assert [i.kind for i in s.issues] == ["unclosed_state"]


def test_new_district_before_close_marks_previous_unclosed():
    s = run('''
-2:{"state_name":"Goa",[
-1:{"district_name":"A",[
1:{"data":[]}
-1:{"district_name":"B",[
1:{"data":[]}
]}
]}
''')
    assert [(b.district_name, b.status) for b in s.blocks] == [("A", rf.UNCLOSED), ("B", rf.OK)]
    assert "before this one was closed" in s.blocks[0].note


def test_stray_and_orphan_lines_are_reported():
    s = run('''
1:{"data":[]}
]}
-2:{"state_name":"Goa",[
hello
]}
''')
    assert [i.kind for i in s.issues] == ["line_outside_district", "stray_close", "unrecognized_line"]
    assert s.blocks == []


def test_district_outside_state_and_crlf_and_bom():
    s = run('﻿-1:{"district_name":"X",[\r\n1:{"data":[]}\r\n]}\r')
    assert s.blocks[0].state_name is None
    assert s.blocks[0].status == rf.OK
    assert [i.kind for i in s.issues] == ["district_outside_state"]

"""Write a small synthetic raw file in the capture format, for tests and the first demo run.

All names, emails and phone numbers are made up. The file deliberately contains:
  * a framework "0:" line before every payload, like the real capture
  * a district that came back empty with a 3:{"api_error":...} line
  * the same office under two districts, and a district name that differs only by case/space
  * one record with a 5-digit pincode (rejected by the contract)
  * one record with an email that fails the warn-level rule
  * fields that the contract does not list yet (division_name, region_name, circle_name)
  * a last district that is never closed (as if the capture stopped part way)

    python scripts/make_sample.py data/sample/india_post_sample.txt
"""
import json
import random
import sys

rng = random.Random(20261207)
FRAMEWORK = '0:{"a":"$@1","f":"","b":"sampleBuildId0000000"}'
_next_id = [22000000]


def office(district, pincode, so_name, ho_name, kind="BO", **override):
    _next_id[0] += 1
    oid = _next_id[0]
    desc = {"BO": "Branch Post Office", "SPO": "Sub Post Office", "HO": "Head Post Office"}[kind]
    name = f"{district.title().replace(' ', '')}{oid % 1000:03d} {'B.O' if kind == 'BO' else 'S.O' if kind == 'SPO' else 'H.O'}"
    rec = {
        "office_id": oid, "office_name": name, "office_type_id": {"BO": 65, "SPO": 66, "HO": 67}[kind],
        "office_type_code": kind, "email_id": f"office{oid}@example.org", "pincode": pincode,
        "contact_number": f"0000{oid % 1000000:06d}", "reporting_office_id": 22500000 + oid % 97,
        "office_status_id": 1, "csi_facility_id": f"PO{oid:011d}", "closed_date": "0001-01-01T00:00:00Z",
        "supported_document_path": "", "admin_flag": False, "sol_id": f"{pincode}01", "pli_id": f"XX{oid:09d}",
        "gstn_code": "", "pao_code": "T", "pao_office_id": "", "pao_office_name": "", "atm_id": "",
        "qr_terminal_id": "", "weg_code": f"WEG{oid % 100000:05d}", "office_level": "", "dac": "",
        "working_days": "Monday,Tuesday,Wednesday,Thursday,Friday,Saturday",
        "working_hours_from": "09:00:00", "working_hours_to": "17:00",
        "valid_from": "2014-03-25T00:00:00Z", "valid_to": "9999-12-31T00:00:00Z", "remarks": "",
        "approval_status": "10001069", "approved_by": "", "created_by": "CSI",
        "created_date": "0001-01-01T00:00:00Z",
        "division_name": f"{district.title()} Division", "region_name": "Sample Region", "circle_name": "Sample Circle",
        "sub_division_name": "", "sub_division_office_id": 0,
        "ho_id": 22360000 + pincode % 1000, "ho_name": ho_name, "hro_id": 0, "hro_name": " ",
        "so_id": oid if kind == "SPO" else 22660000 + pincode % 1000, "so_name": so_name, "sro_id": 0, "sro_name": " ",
        "accounting_office_id": 22360000 + pincode % 1000, "accounting_office_name": ho_name,
        "bo_id": oid if kind == "BO" else 0, "bo_name": name if kind == "BO" else " ",
        "ddo_code": f"{30000000 + oid % 999999}", "ddo_office_id": 22360000 + pincode % 1000,
        "ddo_office_name": ho_name, "reporting_office_name": "", "office_type_desc": desc,
        "head_of_the_office": "", "urban_rural": rng.choice(["", "Urban", "Rural"]),
    }
    rec.update(override)
    return rec


def payload(records):
    return "1:" + json.dumps({"data": records, "success": True, "message": "list retrieved successfully",
                              "error": None}, separators=(",", ":"))


def offices(district, base_pin, n):
    return [office(district, base_pin + i % 7, f"{district.title()} S.O", f"{district.title()} H.O",
                   kind="SPO" if i == 0 else "BO") for i in range(n)]


def district(name, records=None, api_error=None, close=True):
    out = [f'-1:{{"district_name":{json.dumps(name)},['] + [FRAMEWORK]
    if records is not None:
        out.append(payload(records))
    if api_error:
        out.append(f'3:{{"api_error":{json.dumps(api_error)}}}')
    if close:
        out.append("]}")
    return out


def main(path):
    lines = []
    # state 1
    lines.append('-2:{"state_name":"Lakshadweep",[')
    lines += district("LAKSHADWEEP DISTRICT", offices("LAKSHADWEEP", 682551, 12))
    lines.append("]}")
    # state 2: errors, duplicates and name variants
    lines.append('-2:{"state_name":"Goa",[')
    north = offices("NORTH GOA", 403501, 40)
    north[5]["pincode"] = 40350                     # five digits: rejected
    north[6]["email_id"] = "not-an-email"            # warn only
    lines += district("NORTH GOA", north)
    lines += district("ALTO-PORVORIM", [], api_error="Error: ALTO-PORVORIM, Goa - Location not found (list retrieved successfully)")
    lines += district("North Goa ", north[:3])      # same offices again, name differs by case/space
    lines += district("SOUTH GOA", offices("SOUTH GOA", 403601, 45))
    lines.append("]}")
    # state 3: the capture stops in the middle of the last district
    lines.append('-2:{"state_name":"Kerala",[')
    lines += district("ERNAKULAM", offices("ERNAKULAM", 682001, 60))
    lines += district("KOLLAM", offices("KOLLAM", 691001, 8), close=False)
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "data/sample/india_post_sample.txt")

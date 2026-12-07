-- Target schema for the pincode pipeline. Safe to run more than once.
-- The office columns of pincode.post_office mirror contracts/post_office.yaml
-- (tests/test_schema_matches_contract.py fails if they drift apart).

CREATE SCHEMA IF NOT EXISTS pincode;

-- The target table: one row per office record per district block, per monthly snapshot.
-- Nothing is deduplicated: the same office can appear under several districts.
CREATE TABLE IF NOT EXISTS pincode.post_office (
    snapshot_month          date         NOT NULL,   -- first day of the month this capture belongs to
    run_id                  text         NOT NULL,
    source_file             text         NOT NULL,
    state_name              text,                    -- exactly as written in the file
    district_name           text,                    -- exactly as written in the file
    block_seq               integer      NOT NULL,   -- district block number in the file (1, 2, ...)
    source_line_no          bigint       NOT NULL,   -- line of the payload this record came from
    record_index            integer      NOT NULL,   -- position inside that payload's data array
    -- contract fields
    office_id               bigint       NOT NULL,
    office_name             text         NOT NULL,
    office_type_id          integer,
    office_type_code        text,
    office_type_desc        text,
    email_id                text,
    pincode                 integer      NOT NULL CHECK (pincode BETWEEN 100000 AND 999999),
    contact_number          text,
    reporting_office_id     bigint,
    reporting_office_name   text,
    office_status_id        integer,
    csi_facility_id         text,
    closed_date             date,
    supported_document_path text,
    admin_flag              boolean,
    sol_id                  text,
    pli_id                  text,
    gstn_code               text,
    pao_code                text,
    pao_office_id           text,
    pao_office_name         text,
    atm_id                  text,
    qr_terminal_id          text,
    weg_code                text,
    office_level            text,
    dac                     text,
    working_days            text,
    working_hours_from      text,
    working_hours_to        text,
    valid_from              date,
    valid_to                date,
    remarks                 text,
    approval_status         text,
    approved_by             text,
    created_by              text,
    created_date            date,
    sub_division_name       text,
    sub_division_office_id  bigint,
    ho_id                   bigint,
    ho_name                 text,
    hro_id                  bigint,
    hro_name                text,
    so_id                   bigint,
    so_name                 text,
    sro_id                  bigint,
    sro_name                text,
    bo_id                   bigint,
    bo_name                 text,
    accounting_office_id    bigint,
    accounting_office_name  text,
    ddo_code                text,
    ddo_office_id           bigint,
    ddo_office_name         text,
    head_of_the_office      text,
    urban_rural             text,
    -- end of contract fields
    contract_warnings       text,                    -- warn-level rules this row broke, '; ' separated
    raw_record              jsonb        NOT NULL,   -- the full source record, including fields not in the contract
    loaded_at               timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (snapshot_month, source_line_no, record_index)
);
CREATE INDEX IF NOT EXISTS post_office_pincode_idx   ON pincode.post_office (snapshot_month, pincode);
CREATE INDEX IF NOT EXISTS post_office_office_id_idx ON pincode.post_office (snapshot_month, office_id);

-- One row per district block in the file (and per structural problem), so api errors,
-- empty districts and unclosed blocks are visible without reading the raw file.
CREATE TABLE IF NOT EXISTS pincode.district_log (
    snapshot_month    date        NOT NULL,
    run_id            text        NOT NULL,
    source_file       text        NOT NULL,
    block_seq         integer,                -- NULL for structure issues outside a district
    state_name        text,
    district_name     text,
    start_line        bigint,
    end_line          bigint,
    status            text        NOT NULL CHECK (status IN ('ok','api_error','no_payload','unclosed','structure_issue')),
    api_error         text,
    response_lines    integer,
    records_found     integer,
    records_loaded    integer,
    records_rejected  integer,
    note              text,
    logged_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS district_log_month_status_idx ON pincode.district_log (snapshot_month, status);

-- Records that broke an error-level contract rule. They are not in post_office.
CREATE TABLE IF NOT EXISTS pincode.rejected_office (
    snapshot_month  date        NOT NULL,
    run_id          text        NOT NULL,
    source_file     text        NOT NULL,
    state_name      text,
    district_name   text,
    block_seq       integer     NOT NULL,
    source_line_no  bigint      NOT NULL,
    record_index    integer     NOT NULL,
    errors          text        NOT NULL,     -- '; ' separated, e.g. 'pincode:range[100000,999999]'
    raw_record      text        NOT NULL,     -- text, not jsonb, so even odd records are kept verbatim
    rejected_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rejected_office_month_idx ON pincode.rejected_office (snapshot_month);

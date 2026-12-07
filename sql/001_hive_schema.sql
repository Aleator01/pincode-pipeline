-- Hive schema for the pincode pipeline. Safe to run more than once.
-- The Spark job runs it before loading; ${WAREHOUSE} is replaced with spark.sql.warehouse.dir.
-- Tables are EXTERNAL Parquet tables partitioned by snapshot_month ('YYYY-MM'); a run
-- overwrites its own month's partition. Dropping a table keeps its files.
-- The office columns of pincode.post_office mirror contracts/post_office.yaml
-- (tests/test_contract.py fails if they drift apart).

CREATE DATABASE IF NOT EXISTS pincode
COMMENT 'India Post office / pincode directory'
LOCATION '${WAREHOUSE}/pincode.db';

-- The target table: one row per office record per district block, per monthly snapshot.
-- Nothing is deduplicated: the same office can appear under several districts.
CREATE EXTERNAL TABLE IF NOT EXISTS pincode.post_office (
    run_id                  STRING,
    source_file             STRING,
    state_name              STRING   COMMENT 'exactly as written in the file',
    district_name           STRING   COMMENT 'exactly as written in the file',
    block_seq               INT      COMMENT 'district block number in the file',
    source_line_no          BIGINT   COMMENT 'line of the payload this record came from',
    record_index            INT      COMMENT 'position inside that payload data array',
    -- contract fields
    office_id               BIGINT,
    office_name             STRING,
    office_type_id          INT,
    office_type_code        STRING,
    office_type_desc        STRING,
    email_id                STRING,
    pincode                 INT,
    contact_number          STRING,
    reporting_office_id     BIGINT,
    reporting_office_name   STRING,
    office_status_id        INT,
    csi_facility_id         STRING,
    closed_date             DATE,
    supported_document_path STRING,
    admin_flag              BOOLEAN,
    sol_id                  STRING,
    pli_id                  STRING,
    gstn_code               STRING,
    pao_code                STRING,
    pao_office_id           STRING,
    pao_office_name         STRING,
    atm_id                  STRING,
    qr_terminal_id          STRING,
    weg_code                STRING,
    office_level            STRING,
    dac                     STRING,
    working_days            STRING,
    working_hours_from      STRING,
    working_hours_to        STRING,
    valid_from              DATE,
    valid_to                DATE,
    remarks                 STRING,
    approval_status         STRING,
    approved_by             STRING,
    created_by              STRING,
    created_date            DATE,
    sub_division_name       STRING,
    sub_division_office_id  BIGINT,
    ho_id                   BIGINT,
    ho_name                 STRING,
    hro_id                  BIGINT,
    hro_name                STRING,
    so_id                   BIGINT,
    so_name                 STRING,
    sro_id                  BIGINT,
    sro_name                STRING,
    bo_id                   BIGINT,
    bo_name                 STRING,
    accounting_office_id    BIGINT,
    accounting_office_name  STRING,
    ddo_code                STRING,
    ddo_office_id           BIGINT,
    ddo_office_name         STRING,
    head_of_the_office      STRING,
    urban_rural             STRING,
    -- end of contract fields
    contract_warnings       STRING   COMMENT 'warn-level rules this row broke, semicolon separated',
    raw_record              STRING   COMMENT 'the full source record as JSON, including fields not in the contract',
    loaded_at               TIMESTAMP
)
COMMENT 'India Post offices, one row per office record per district block'
PARTITIONED BY (snapshot_month STRING)
STORED AS PARQUET
LOCATION '${WAREHOUSE}/pincode.db/post_office';

-- One row per district block in the file (and per structural problem), so api errors,
-- empty districts and unclosed blocks are visible without reading the raw file.
CREATE EXTERNAL TABLE IF NOT EXISTS pincode.district_log (
    run_id            STRING,
    source_file       STRING,
    block_seq         INT      COMMENT 'NULL for structure issues outside a district',
    state_name        STRING,
    district_name     STRING,
    start_line        BIGINT,
    end_line          BIGINT,
    status            STRING   COMMENT 'ok, api_error, no_payload, unclosed or structure_issue',
    api_error         STRING,
    response_lines    INT,
    records_found     INT,
    records_loaded    INT,
    records_rejected  INT,
    note              STRING,
    logged_at         TIMESTAMP
)
PARTITIONED BY (snapshot_month STRING)
STORED AS PARQUET
LOCATION '${WAREHOUSE}/pincode.db/district_log';

-- Records that broke an error-level contract rule. They are not in post_office.
CREATE EXTERNAL TABLE IF NOT EXISTS pincode.rejected_office (
    run_id          STRING,
    source_file     STRING,
    state_name      STRING,
    district_name   STRING,
    block_seq       INT,
    source_line_no  BIGINT,
    record_index    INT,
    errors          STRING   COMMENT 'semicolon separated, e.g. pincode:range[100000,999999]',
    raw_record      STRING,
    rejected_at     TIMESTAMP
)
PARTITIONED BY (snapshot_month STRING)
STORED AS PARQUET
LOCATION '${WAREHOUSE}/pincode.db/rejected_office';

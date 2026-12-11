/* Store the current Titan TAH value for each receipt and application pair. */
CREATE TABLE tsp.titan_case_ta_hit (
    receipt_number VARCHAR(30) NOT NULL,
    application_id INTEGER NOT NULL REFERENCES landing.application_id_lookup (application_id),
    is_tah BOOLEAN NOT NULL,
    created_date TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    modified_date TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (application_id, receipt_number)
);

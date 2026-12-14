/* Store the current Titan TAH value for each application. */
CREATE TABLE tsp.titan_case_ta_hit (
    application_id INTEGER PRIMARY KEY REFERENCES landing.application_id_lookup (application_id),
    is_tah BOOLEAN NOT NULL,
    created_date TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    modified_date TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

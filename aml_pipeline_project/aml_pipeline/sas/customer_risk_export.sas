/* sas/customer_risk_export.sas
   ─────────────────────────────────────────────────────────────────────────────
   SAS script that simulates the legacy risk scoring workflow
   common in large banks and financial institutions.

   Context:
     Many banks (including global institutions) still run SAS for:
     - Statistical risk model scoring (SAS Risk Dimensions)
     - AML transaction monitoring (SAS Anti-Money Laundering)
     - Regulatory capital calculation (SAS for Banking)

   This script:
     1. Reads a customer master dataset
     2. Applies a simplified risk scoring model
     3. Flags PEP and sanctions matches
     4. Exports results as .sas7bdat for downstream consumption

   In the pipeline, this output is read by ingestion/sas_exporter.py
   and loaded into BigQuery Bronze layer.

   To run:
     sas sas/customer_risk_export.sas
   ─────────────────────────────────────────────────────────────────────────────
*/

/* ── Library setup ────────────────────────────────────────────────────────── */
LIBNAME aml_out './sas/output';
LIBNAME aml_in  './data';

OPTIONS NOXWAIT NOXSYNC;

/* ── Macro: Risk score calculation ───────────────────────────────────────── */
/* This macro encapsulates the risk scoring logic so it can be reused        */
/* across different customer segments.                                        */

%MACRO calculate_risk_score(
    pep_weight        = 30,
    sanctions_weight  = 50,
    adverse_media_wt  = 10,
    kyc_expired_wt    = 20,
    high_volume_wt    = 15
);

    /* Apply weighted risk scoring formula */
    risk_score = 0;

    /* PEP (Politically Exposed Person) contributes heavily */
    IF pep_flag = 1       THEN risk_score = risk_score + &pep_weight;

    /* Sanctions match is highest risk factor */
    IF sanctions_flag = 1 THEN risk_score = risk_score + &sanctions_weight;

    /* Adverse media is a soft signal */
    IF adverse_media_flag = 1 THEN risk_score = risk_score + &adverse_media_wt;

    /* Expired KYC means we can't verify the customer */
    IF kyc_status = 'EXPIRED' OR kyc_status = 'REJECTED'
        THEN risk_score = risk_score + &kyc_expired_wt;

    /* High transaction volume relative to declared income */
    IF avg_monthly_volume > expected_monthly_volume * 3
        THEN risk_score = risk_score + &high_volume_wt;

    /* Cap at 100 */
    IF risk_score > 100 THEN risk_score = 100;
    IF risk_score < 0   THEN risk_score = 0;

    /* Assign risk tier based on score */
    IF      risk_score >= 70 THEN risk_tier = 'HIGH';
    ELSE IF risk_score >= 40 THEN risk_tier = 'MEDIUM';
    ELSE                          risk_tier = 'LOW';

%MEND calculate_risk_score;


/* ── Step 1: Load customer master data ───────────────────────────────────── */

DATA work.customers_raw;
    SET aml_in.customers;

    /* Standardise string fields */
    country        = UPCASE(STRIP(country));
    kyc_status     = UPCASE(STRIP(kyc_status));
    source_of_funds = UPCASE(STRIP(source_of_funds));

    /* Derive account age */
    account_age_days = TODAY() - INPUT(account_open_date, YYMMDD10.);

    /* Flag new accounts (higher risk) */
    IF account_age_days < 90 THEN new_account_flag = 1;
    ELSE new_account_flag = 0;

    /* Convert SAS date to readable format */
    FORMAT account_open_date DATE9.;
    FORMAT _loaded_at DATETIME20.;
RUN;

PROC PRINT DATA=work.customers_raw (OBS=5);
    TITLE 'Sample: Customer Master (first 5 rows)';
RUN;


/* ── Step 2: PEP and Sanctions screening ─────────────────────────────────── */
/* In production this would join to a live sanctions database                */
/* (e.g., OFAC SDN list, UN consolidated list)                              */

DATA work.customers_screened;
    SET work.customers_raw;

    /* Simplified: flag known high-risk country codes */
    IF country IN ('KP', 'IR', 'RU', 'MM') THEN sanctions_flag = 1;
    ELSE IF sanctions_flag = . THEN sanctions_flag = 0;

    /* Default PEP and adverse media if missing */
    IF pep_flag          = . THEN pep_flag          = 0;
    IF adverse_media_flag = . THEN adverse_media_flag = 0;
RUN;


/* ── Step 3: Apply risk scoring model ────────────────────────────────────── */

DATA work.customers_scored;
    SET work.customers_screened;

    /* Call the risk scoring macro */
    %calculate_risk_score(
        pep_weight       = 30,
        sanctions_weight = 50,
        adverse_media_wt = 10,
        kyc_expired_wt   = 20,
        high_volume_wt   = 15
    );

    /* Add model metadata */
    LENGTH model_version $20 sas_model_version $20;
    model_version     = 'SAS_AML_v4.2.1';
    model_run_date    = TODAY();
    FORMAT model_run_date DATE9.;
    _sas_export_ts    = DATETIME();
    FORMAT _sas_export_ts DATETIME20.;

    /* Enhanced Due Diligence flag */
    IF risk_tier = 'HIGH' THEN enhanced_due_diligence = 1;
    ELSE enhanced_due_diligence = 0;
RUN;


/* ── Step 4: Descriptive statistics (for validation) ─────────────────────── */

PROC MEANS DATA=work.customers_scored N MEAN STD MIN MAX;
    VAR risk_score avg_monthly_volume account_age_days;
    TITLE 'Risk Score Distribution Summary';
RUN;

PROC FREQ DATA=work.customers_scored;
    TABLES risk_tier * kyc_status / CHISQ;
    TITLE 'Risk Tier by KYC Status';
RUN;


/* ── Step 5: Export to SAS7BDAT ──────────────────────────────────────────── */

DATA aml_out.customer_risk_export;
    SET work.customers_scored;
    KEEP
        customer_id
        risk_score
        pep_flag
        sanctions_flag
        adverse_media_flag
        kyc_status
        kyc_last_review_date
        expected_monthly_volume
        source_of_funds
        enhanced_due_diligence
        risk_tier
        model_version
        model_run_date
        _sas_export_ts;
RUN;

/* ── Step 6: Also export as CSV for Python ingestion ─────────────────────── */

PROC EXPORT
    DATA    = work.customers_scored
    OUTFILE = './sas/customer_risk_export.csv'
    DBMS    = CSV
    REPLACE;
RUN;

%PUT NOTE: Export complete. Rows exported: %SYSFUNC(ATTRN(%SYSFUNC(OPEN(aml_out.customer_risk_export)), NOBS));
%PUT NOTE: Output: ./sas/output/customer_risk_export.sas7bdat;
%PUT NOTE: Output: ./sas/customer_risk_export.csv;

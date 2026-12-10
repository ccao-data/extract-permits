"""
Chicago Permit Ingest Process - Automation

This script automates the current process for cleaning permit data from the Chicago Data Portal's Building Permits table
and preparing it for upload to iasWorld via SmartFile. This involves fetching the data, cleaning up certain fields,
organizing columns to match the SmartFile template, and outputting permits to Excel workbooks: one upload workbook
for permits that pass every check, and three review workbooks (split evenly, keeping same-address permits together)
for permits that need analyst attention. Each workbook contains a "Permits" tab with inline error formulas and
validation, and a "Universe of Valid PINs" tab used for PIN validation. Rows are sorted by street name, direction and
number; the address is black when unique and alternates purple / green for each group of rows sharing an address.

The following optional environment variables can be set:
    AWS_ATHENA_S3_STAGING_DIR: S3 path where Athena query results are stored
    AWS_REGION: Region that AWS operations should be run in

The script also expects three positional arguments:
    * start_date (str, YYYY-MM-DD): The lower bound date to use for filtering permits
    * end_date (str, YYYY-MM-DD): The upper bound date to use for filtering
    * deduplicate (bool): Whether to filter out permits that already exist in iasworld
"""

import copy
import decimal
import os
import re
import sys
from datetime import datetime

import numpy as np
import pandas as pd
import requests
import xlsxwriter
from pyathena import connect
from pyathena.cursor import Cursor
from pyathena.pandas.util import as_pandas

SHEET_PASSWORD = "chicago_permits"

# Shared property blocks
_base = {
    "font_name": "Arial",
    "locked": True,
    "align": "left",
    "text_wrap": False,
    "num_format": "0.##",
    "border": 1,
    "border_color": "#AAAAAA",
}
_unlocked = {**_base, "locked": False}
_hyperlink = {"font_color": "blue", "underline": True}
_pin_num = {"num_format": "@"}
_date_num = {"num_format": "mm/dd/yyyy"}

# Cell format constants
FORMAT_BOLD = {**_base, "bold": True}
FORMAT_LOCKED_NORMAL = _base
FORMAT_HYPERLINK = {**_base, **_hyperlink}
FORMAT_UNLOCKED_NORMAL = _unlocked
FORMAT_UNLOCKED_WRAP = {**_unlocked, "text_wrap": True}
FORMAT_LOCKED_WRAP = {**_base, "text_wrap": True}
FORMAT_CHECKBOX = {**_unlocked, "align": "center"}
FORMAT_PIN_UNLOCKED = {**_unlocked, **_pin_num}
FORMAT_DATE_UNLOCKED = {**_unlocked, **_date_num}
FORMAT_HYPERLINK_UNLOCKED = {**_unlocked, **_hyperlink}
FORMAT_ADDRESS_PURPLE = {**_unlocked, "font_color": "#7030A0", "bold": True}
FORMAT_ADDRESS_GREEN = {**_unlocked, "font_color": "#00804A", "bold": True}

# Font formats for the Applicant Street Address column, keyed by the color
# label that assign_address_colors() produces. Unique addresses are black;
# groups of rows that share an address alternate purple / green so that
# neighboring groups are easy to tell apart.
ADDRESS_COLOR_FORMATS = {
    "black": FORMAT_UNLOCKED_NORMAL,
    "purple": FORMAT_ADDRESS_PURPLE,
    "green": FORMAT_ADDRESS_GREEN,
}


# PERMIT_COLUMNS
#
# Key for every column on the "Permits" sheet.
#
# Each value is a dict with the following keys:
#
#   col_idx (int, required)
#       Zero-based integer position of this column in the Excel sheet.
#       Values must form a contiguous sequence starting at 0 with no gaps
#       or duplicates (enforced by the assert below).
#
#   header (str, required)
#       The human-readable column header written to row 0 of the sheet.
#
#   src (str, optional)
#       The DataFrame column name to read the cell value from.
#       None or missing means the column has no source data (e.g.
#       computed columns like "Row Number" and "Errors", or blank
#       analyst-editable columns like "Reviewer Name").
#
#   width (int | float, required)
#       The default column width in Excel character units.
#
#   fmt (str, required)
#       A FORMAT_* constant (defined above) that selects the xlsxwriter
#       cell format to apply to this column.
#
#   cell_type (str, required)
#       Controls how each data cell is written. Recognised values:
#         "normal"           — plain ws.write() call.
#         "row_number"       — writes the 1-based row index.
#         "formula"          — writes the TEXTJOIN error-check formula.
#         "checkbox"         — inserts a checkbox (no data value).
#         "pin"              — zero-pads value to 14 digits before writing.
#         "date"             — parses value and writes as an Excel date serial.
#         "suggested_pins"   — hyperlink formula if single 14-digit PIN,
#                              plain text otherwise.
#         "hyperlink_locked" — value is already an Excel HYPERLINK formula string.
#         "address"          — plain write, with a font color that marks
#                              duplicate addresses (see assign_address_colors).
#
#   city_name (str, optional)
#       The column name as it appears in the raw Chicago Data Portal download.
#       Used by organize_columns() to rename raw columns to their internal
#       `src` names. Omit if the column has no corresponding source field.
#
#   iasworld_name (str, optional)
#       The column name in the iasWorld/SmartFile schema. Used by
#       deduplicate_permits() to map workbook columns to iasWorld columns
#       for deduplication joins. Omit if the column is not uploaded to iasWorld.
#
#   error_formula (callable, optional)
#       A lambda(row, col) -> str that returns one or more Excel IF() clauses
#       (comma-separated) to include in the TEXTJOIN Errors formula for this
#       column. Each clause should evaluate to an error message string or "".
#       Omit if no per-cell validation is needed for this column.
#       This runs in parallel to the python_validator and should be updated
#       whenever those formulas are updated.
#
#   python_validator (callable, optional)
#       A lambda(row_series, colname) -> bool that returns True if this column's
#       value in the given DataFrame row would trigger any clause in
#       error_formula. This runs in parallel to the error_formula and should be
#       updated whenever those formulas are updated.
#
#   validation (dict, optional)
#       An xlsxwriter data_validation() options dict to apply to the column's
#       data range. The special placeholders {COL} and {ERRORS_COL} in the
#       "value" string are substituted at write time with the correct Excel
#       column letters. Omit if no Excel data validation is needed.
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
PERMIT_COLUMNS = {
    "errors": {
        "col_idx": 0,
        "header": "Errors",
        "src": None,
        "width": 25,
        "fmt": FORMAT_LOCKED_WRAP,
        "cell_type": "formula",
    },
    "ready": {
        "col_idx": 1,
        "header": "Ready",
        "src": None,
        "width": 10,
        "fmt": FORMAT_CHECKBOX,
        "cell_type": "checkbox",
        "validation": {
            "validate": "custom",
            "value": '=${ERRORS_COL}2=""',
            "show_error": True,
            "error_type": "stop",
            "error_title": "Errors not resolved",
            "error_message": "This row still has errors. Fix them before marking ready.",
        },
    },
    "pin": {
        "col_idx": 2,
        "header": "PIN",
        "src": "pin",
        "city_name": "pin_final",
        "iasworld_name": "parid",
        "width": 25,
        "fmt": FORMAT_PIN_UNLOCKED,
        "cell_type": "pin",
        # Use two COUNTIFs: one against bare 14-digit PINs (column A),
        # one against hyphenated PINs (column B), so that copy-pastes
        # from iasWorld or the public PIN detail page (which include
        # hyphens) validate without stripping.
        "error_formula": lambda row, col: (
            f'IF(LEN(TRIM({col}{row}))=0, "Missing PIN", ""), '
            f'IF(LEN(SUBSTITUTE({col}{row},"-",""))<>14, "PIN is not 14 digits", ""), '
            f'IF(OR(COUNTIF(\'Universe of Valid PINs\'!A:A,SUBSTITUTE({col}{row},"-","")),COUNTIF(\'Universe of Valid PINs\'!B:B,{col}{row})), "", "PIN is invalid")'
        ),
        # PIN universe membership is checked separately in
        # partition_permits() because it requires external universe_df.
        "python_validator": lambda r, col: (
            not str(r.get(col) or "").strip()
            or len(str(r.get(col) or "").replace("-", "")) != 14
        ),
        "validation": {
            "validate": "custom",
            "value": (
                "=OR("
                'COUNTIF(\'Universe of Valid PINs\'!$A:$A,SUBSTITUTE({COL}2,"-",""))>0,'
                "COUNTIF('Universe of Valid PINs'!$B:$B,{COL}2)>0"
                ")"
            ),
            "ignore_blank": False,
            "show_error": True,
            "error_type": "stop",
            "error_title": "Invalid PIN",
            "error_message": "PIN must be 14 digits (hyphens excluded) and exist in the Universe of Valid PINs.",
        },
    },
    "suggested_pins": {
        "col_idx": 3,
        "header": "Suggested PINs",
        "src": "suggested_pins",
        "width": 50,
        "fmt": FORMAT_UNLOCKED_WRAP,
        "cell_type": "suggested_pins",
        "validation": {
            "validate": "custom",
            # We want an error validation to trigger any time a change is implemented.
            # But we cannot lock the column because it makes copying and pasting between
            # columns difficult.
            "value": '={COL}2="Impossible Match"',
            "error_type": "warning",
            "show_error": True,
            "error_title": "Suggested PINs",
            "error_message": "Make sure that changes to PIN values are in PIN column.",
        },
    },
    "cookviewer": {
        "col_idx": 4,
        "header": "CookViewer",
        "src": "property_address",
        "width": 30,
        "fmt": FORMAT_HYPERLINK,
        "cell_type": "hyperlink_locked",
    },
    "applicant_street_address": {
        "col_idx": 5,
        "header": "Applicant Street Address",
        "src": "applicant_street_address",
        "city_name": "Address",
        "iasworld_name": "note2",
        "width": 25,
        "fmt": FORMAT_UNLOCKED_NORMAL,
        "cell_type": "address",
        "error_formula": lambda row, col: (
            f'IF(LEN(TRIM({col}{row}))=0, "Missing Applicant Street Address", ""), '
            f'IF(LEN({col}{row})>40, "Address > 40 characters", "")'
        ),
        "python_validator": lambda r, col: (
            not str(r.get(col) or "").strip()
            or len(str(r.get(col) or "")) > 40
        ),
        "validation": {
            "validate": "text length",
            "criteria": "between",
            "minimum": 1,
            "maximum": 40,
            "show_error": True,
            "error_type": "stop",
            "error_title": "Invalid Address",
            "error_message": "Address must be between 1 and 40 characters.",
        },
    },
    "local_permit_no": {
        "col_idx": 6,
        "header": "Local Permit No.",
        "src": "permit_no",
        "city_name": "permit_",
        "iasworld_name": "user28",
        "width": 25,
        "fmt": FORMAT_LOCKED_NORMAL,
        "cell_type": "normal",
        "error_formula": lambda row, col: (
            f'IF(LEN(TRIM({col}{row}))=0, "Missing Permit Number", "")'
        ),
        "python_validator": lambda r, col: not str(r.get(col) or "").strip(),
    },
    "issue_date": {
        "col_idx": 7,
        "header": "Issue Date",
        "src": "issue_date",
        "city_name": "issue_date",
        "iasworld_name": "permdt",
        "width": 25,
        "fmt": FORMAT_DATE_UNLOCKED,
        "cell_type": "date",
        "error_formula": lambda row, col: (
            f'IF(OR(NOT(ISNUMBER({col}{row})), {col}{row}=""), "Missing or Invalid Issue Date", "")'
        ),
        "python_validator": lambda r, col: not str(r.get(col) or "").strip(),
        "validation": {
            "validate": "date",
            "criteria": "greater than or equal to",
            "value": "1900-01-01",
            "show_error": True,
            "error_type": "stop",
            "error_title": "Invalid Date",
            "error_message": "Issue Date must be a valid date.",
        },
    },
    "amount": {
        "col_idx": 8,
        "header": "Amount",
        "src": "amount",
        "city_name": "reported_cost",
        "iasworld_name": "amount",
        "width": 25,
        "fmt": FORMAT_UNLOCKED_NORMAL,
        "cell_type": "normal",
        "error_formula": lambda row, col: (
            f'IF(OR({col}{row}="", NOT(ISNUMBER({col}{row}))), "Missing Amount", ""), '
            f'IF(AND(ISNUMBER({col}{row}), {col}{row}<1), "Amount must be at least 1", ""), '
            f'IF(AND(ISNUMBER({col}{row}), {col}{row}>2147483647), "Amount must be less than 2,147,483,647", "")'
        ),
        "python_validator": lambda r, col: (
            pd.isna(r.get(col))
            or not str(r.get(col) or "").strip()
            or not (1 <= float(r.get(col, 1)) <= 2147483647)
        ),
        "validation": {
            "validate": "custom",
            "value": "=AND(ISNUMBER({COL}2),{COL}2>=1,{COL}2<=2147483647)",
            "show_error": True,
            "error_type": "stop",
            "error_title": "Invalid Amount",
            "error_message": "Amount must be a whole number between 1 and 2,147,483,647.",
        },
    },
    "applicant_city_state_zip": {
        "col_idx": 9,
        "header": "Applicant City, State, Zip",
        "src": "applicant_city_state_zip",
        "city_name": "city_state",
        "width": 25,
        "fmt": FORMAT_UNLOCKED_NORMAL,
        "cell_type": "normal",
    },
    "matched_keywords": {
        "col_idx": 10,
        "header": "Matched Keywords",
        "src": "matched_keywords",
        "width": 25,
        "fmt": FORMAT_LOCKED_NORMAL,
        "cell_type": "normal",
    },
    "work_description": {
        "col_idx": 11,
        "header": "Work Description",
        "src": "work_description",
        "city_name": "work_description",
        "iasworld_name": "user43",
        "width": 50,
        "fmt": FORMAT_UNLOCKED_WRAP,
        "cell_type": "normal",
        "error_formula": lambda row, col: (
            f'IF(LEN(TRIM({col}{row}))=0, "Missing Work Description", ""), '
            f'IF(LEN({col}{row})>2000, "Work Description > 2000 characters", "")'
        ),
        "python_validator": lambda r, col: (
            not str(r.get(col) or "").strip()
            or len(str(r.get(col) or "")) > 2000
        ),
        "validation": {
            "validate": "text length",
            "criteria": "between",
            "minimum": 1,
            "maximum": 2000,
            "show_error": True,
            "error_type": "stop",
            "error_title": "Invalid Work Description",
            "error_message": "Work Description must be between 1 and 2000 characters.",
        },
    },
    "applicant": {
        "col_idx": 12,
        "header": "Applicant",
        "src": "applicant",
        "city_name": "contact_1_name",
        "iasworld_name": "user21",
        "width": 35,
        "fmt": FORMAT_UNLOCKED_WRAP,
        "cell_type": "normal",
        "error_formula": lambda row, col: (
            f'IF(LEN(TRIM({col}{row}))=0, "Missing Applicant", ""), '
            f'IF(LEN({col}{row})>50, "Applicant Name > 50 characters", "")'
        ),
        "python_validator": lambda r, col: (
            not str(r.get(col) or "").strip()
            or len(str(r.get(col) or "")) > 50
        ),
        "validation": {
            "validate": "text length",
            "criteria": "between",
            "minimum": 1,
            "maximum": 50,
            "show_error": True,
            "error_type": "stop",
            "error_title": "Invalid Applicant",
            "error_message": "Applicant must be between 1 and 50 characters.",
        },
    },
    "reviewer_name": {
        "col_idx": 13,
        "header": "Reviewer Name",
        "src": None,
        "width": 25,
        "fmt": FORMAT_UNLOCKED_NORMAL,
        "cell_type": "normal",
    },
    "reviewer_notes": {
        "col_idx": 14,
        "header": "Reviewer Notes",
        "src": None,
        "width": 75,
        "fmt": FORMAT_UNLOCKED_WRAP,
        "cell_type": "normal",
    },
}

# Validate that col_idx values form a contiguous sequence starting at 0
# with no duplicates. This catches mistakes like skipped or repeated indices
# when columns are added or reordered.
assert sorted(cd["col_idx"] for cd in PERMIT_COLUMNS.values()) == list(
    range(len(PERMIT_COLUMNS))
), (
    "PERMIT_COLUMNS col_idx values must be unique and form a contiguous sequence starting at 0"
)

# Derived ordered sequence of column definitions, sorted by col_idx.
# Use this for any iteration that depends on column order.
PERMIT_COLUMNS_BY_IDX = sorted(
    PERMIT_COLUMNS.values(), key=lambda cd: cd["col_idx"]
)

# Number of columns to freeze on the left (Errors, Ready, PIN)
FREEZE_COLS = 3


def partition_permits(
    df: pd.DataFrame, chicago_pin_universe: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split df into (upload_df, review_df) based on whether each row passes
    all validations.  Derives checks from the python_validator key in each
    PERMIT_COLUMNS.
    Rows that pass every check and the pin_universe match will be present in the
    dataframe that comprises the first element of the returned tuple; rows with
    any failures will be present as part of the dataframe in the second
    element.
    """
    valid_pins = set(chicago_pin_universe["pin"].astype(str).str.zfill(14))

    def row_has_error(row):
        for col_def in PERMIT_COLUMNS_BY_IDX:
            validator = col_def.get("python_validator")
            if validator and validator(row, col_def["src"]):
                return True
        # PIN universe check (mirrors the third IF in pin's error_formula)
        pin_val = str(row.get("pin") or "").replace("-", "").zfill(14)
        if pin_val not in valid_pins:
            return True
        return False

    mask = df.apply(row_has_error, axis=1)
    return df[~mask].reset_index(drop=True), df[mask].reset_index(drop=True)


def parse_args() -> tuple[str, str, bool]:
    """Helper function to parse and validate command line args to this script"""
    if len(sys.argv) < 4:
        print(
            "Usage: permit_cleaning.py <start_date> <end_date> <deduplicate>"
        )
        sys.exit(1)

    start_date_str, end_date_str, deduplicate = (
        sys.argv[1],
        sys.argv[2],
        sys.argv[3],
    )

    try:
        start_date = datetime.strptime(start_date_str, "%Y-%m-%d")
    except ValueError:
        print(
            f"Invalid start_date format: '{start_date_str}'. Expected YYYY-MM-DD."
        )
        sys.exit(1)

    try:
        end_date = datetime.strptime(end_date_str, "%Y-%m-%d")
    except ValueError:
        print(
            f"Invalid end_date format: '{end_date_str}'. Expected YYYY-MM-DD."
        )
        sys.exit(1)

    if end_date < start_date:
        print("Error: end_date must be later than or equal to start_date.")
        sys.exit(1)

    deduplicate = deduplicate.lower() == "true"

    return start_date_str, end_date_str, deduplicate


def get_current_assessment_year(cursor: Cursor) -> str:
    """Query Athena for the current assessment year"""
    # Use PARDAT as the source of truth for the current assessment year.
    # This choice is somewhat arbitrary, since we could theoretically use
    # any table as the source of truth for this info, but PARDAT feels
    # relevant given that it is the base for our PIN universe and the
    # main purpose of this year is to help us construct that universe
    cursor.execute("""
        SELECT MAX(taxyr)
        FROM iasworld.pardat
        WHERE cur = 'Y'
            AND deactivat IS NULL
    """)
    return cursor.fetchall()[0][0]


def get_pin_cache_filename(year: str) -> str:
    """Given a year, return the name of a file that we can use to cache
    distinct PINs in that year"""
    return f"chicago_pin_universe_{year}.csv"


def pull_existing_pins_from_athena(cursor: Cursor, year: str) -> pd.DataFrame:
    """Connect to Athena and download all PINs in Chicago for a given year,
    saving the resulting data to a cache file according to the year."""
    SQL_QUERY = """
    SELECT
        CAST(u.pin AS varchar) AS pin,
        CAST(u.pin10 AS varchar) AS pin10,
        a.prop_address_full
    FROM default.vw_pin_universe u
    LEFT JOIN default.vw_pin_address a
        ON u.pin = a.pin
        AND u.year = a.year
    WHERE u.triad_name = 'City'
    AND u.year = %(year)s
    ORDER BY u.pin, a.prop_address_full
    """
    cursor.execute(SQL_QUERY, {"year": year})
    chicago_pin_universe = as_pandas(cursor)
    pin_cache_filename = get_pin_cache_filename(year)
    chicago_pin_universe.to_csv(pin_cache_filename, index=False)

    return chicago_pin_universe


def download_permits(start_date: str, end_date: str) -> pd.DataFrame:
    """Download permits from the Chicago open data portal in the dataframe
    with issue dates between `start_date` and `end_date`"""
    params = {
        # Assume we've already validated the start and end date strings for
        # YYYY-MM-DD format
        "$where": f"issue_date between '{start_date}' and '{end_date}'",
        "$order": "issue_date DESC",
        "$limit": 10000000,  # Artificial limit to override the default
    }
    url = "https://data.cityofchicago.org/resource/ydr8-5enu.json"
    permits_response = requests.get(url, params=params)
    permits_response.raise_for_status()
    permits = permits_response.json()
    permits_df = pd.DataFrame(permits)
    return permits_df


def expand_multi_pin_permits(df):
    """
    Data from the Chicago open data permits table (data this script works with) has rows uniquely identified by permit number.
    Permits can apply to multiple PINs, in which case the PIN_LIST column will
    be a pipe-separated value representing multiple PINs.
    We want rows that are uniquely identified by PIN and permit number.
    This function creates new rows for each PIN in multi-PIN permits and saves the relevant PIN in pin_solo.
    """

    def parse_pin_list(pin_list_str):
        """Parse the PIN_LIST column. The column is formatted like so:

        * If no PINs are in the list, the value is NA, and we want to keep it
        * Otherwise, PINs are stored as pipe-separated values, and we want to
          parse them as lists so that we can pivot them out to one
          permit per PIN
        """
        if pd.isna(pin_list_str):
            return np.nan
        elif " | " in pin_list_str:
            pin_list = pin_list_str.split(" | ")
            # Remove duplicates while maintaining list order
            return list(dict.fromkeys(pin_list))
        else:
            return [pin_list_str]

    df["pin_list"] = df["pin_list"].apply(parse_pin_list)

    # Retain rows where pin_list is NA, since the pivot operation will
    # remove them but we want to keep them
    na_rows = df[df["pin_list"].isna()]
    df = df.dropna(subset=["pin_list"])

    # Pivot the dataframe longer by "pin_list" so that we have one row
    # per PIN with "solo_pin" being the PIN column
    df = (
        df.explode("pin_list")
        .reset_index(drop=True)
        .rename(columns={"pin_list": "solo_pin"})
    )

    # Add a column to track the position of the PIN in the PIN list for
    # ordering, starting at 1
    df["pin_type"] = df.groupby("permit_").cumcount() + 1
    df["pin_type"] = "pin" + df["pin_type"].astype(str)

    # Add back the NA rows
    df = pd.concat([df, na_rows], ignore_index=True)

    # Sort by the permit number, then the position of the PIN in the list,
    # so that PINs will be in order of their permit number and list position
    # in the output table
    df = df.sort_values(by=["permit_", "pin_type"]).reset_index(drop=True)

    return df


# update pin to match formatting of iasWorld
def format_pin(df):
    # iasWorld format doesn't include dashes
    df["pin_final"] = df["solo_pin"].astype("string").str.replace("-", "")

    # add zeros to 10-digit PINs to transform into 14-digits PINs
    def pad_pin(pin):
        if not pd.isna(pin):
            if len(pin) == 10:
                return pin + "0000"
            else:
                return pin
        else:
            return ""

    df["pin_final"] = df["pin_final"].apply(pad_pin)
    return df


# Eliminate columns not included in permit upload and rename to simple internal names
def organize_columns(df):
    address_columns = ["street_number", "street_direction", "street_name"]
    df[address_columns] = df[address_columns].fillna("")
    df["Address"] = df[address_columns].astype("string").agg(" ".join, axis=1)

    df["issue_date"] = pd.to_datetime(
        df["issue_date"], format="%Y-%m-%dT%H:%M:%S.%f", errors="coerce"
    ).dt.strftime("%-m/%-d/%Y")

    # Derived from PERMIT_COLUMNS: city_name -> src
    column_renaming_dict = {
        col["city_name"]: col["src"]
        for col in PERMIT_COLUMNS.values()
        if col.get("city_name") and col.get("src")
    }

    data_relevant = df[
        [col for col in df.columns if col in column_renaming_dict]
    ]
    data_renamed = data_relevant.rename(columns=column_renaming_dict)

    column_order = [
        col["src"]
        for col in PERMIT_COLUMNS_BY_IDX
        if col.get("city_name") and col.get("src")
    ]

    data_all_cols = data_renamed.assign(
        **{col: None for col in column_order if col not in data_renamed}
    )
    data_ordered = data_all_cols[column_order]
    return data_ordered


def shorten_applicant_names(df):
    """Abbreviate common long words in the Applicant field to help stay
    within the 50-character iasWorld limit."""
    name_shortening_dict = {
        "ASSOCIATION": "ASSN",
        "COMPANY": "CO",
        "BUILDING": "BLDG",
        "FOUNDATION": "FNDN",
        "ILLINOIS": "IL",
        "STREET": "ST",
        "BOULEVARD": "BLVD",
        "AVENUE": "AVE",
        "APARTMENT": "APT",
        "APARTMENTS": "APTS",
        "MANAGEMENT": "MGMT",
        "CORPORATION": "CORP",
        "INCORPORATED": "INC",
        "LIMITED": "LTD",
        "PLAZA": "PLZ",
    }
    df["applicant"] = df["applicant"].replace(name_shortening_dict, regex=True)
    return df


def round_amount(df):
    """Round Amount to the nearest dollar — SmartFile does not accept
    decimal amounts."""
    df["amount"] = (
        pd.to_numeric(df["amount"], errors="coerce").round().astype("Int64")
    )
    return df


# List of keywords to identify likely assessable permits.
# This is produced via a document provided by Valuations
# and Data Integrity.
# Build was in the provided document
# but is a component of too many words (building)

keywords = [
    "Addition",
    "Elevator",
    "Window",
    "Construction",
    "Garage",
    "Roof",
    "Demolition",
    "HVAC",
    "Flatwork",
    "Expand",
    "Basement",
    "Alarm",
    "Fire",
    "Bathroom",
    "Solar",
    "New",
    "Attic",
    "Vacant",
    "Conversion",
    "Rehab",
    "Enclosed porch",
    "Alteration",
    "EFP",
    "ADU",
    "A.D.U.",
    "Coach",
    "Accessory",
    "Extension",
    "Dormer",
    "Erect",
    "Proposed",
    "Wreck",
    "Finish",
    "Rec Room",
    "Convert",
    "Recreation room",
    "Sun Room",
    "Season",
]


# Join addresses and format columns
def add_address_link_and_suggested_pins(df, chicago_pin_universe):
    # Collapse multiple pins per address into a single comma-separated string.
    # Rename to suggested_pins before the merge to avoid colliding with the
    # existing pin column already in df.
    pin_map = (
        chicago_pin_universe.groupby(["prop_address_full"])["pin"]
        .apply(lambda pins: ", ".join(pins.astype(str).unique()))
        .reset_index()
        .rename(columns={"pin": "suggested_pins"})
    )

    # Merge using the collapsed mapping
    df = df.merge(
        pin_map,
        left_on=["applicant_street_address"],
        right_on=["prop_address_full"],
        how="left",
    )

    # Insert property_address column right after the applicant_street_address column
    df.insert(
        df.columns.get_loc("applicant_street_address") + 1,
        "property_address",
        df["applicant_street_address"],
    )

    # Suggested PINs (replace NA with empty string)
    df["suggested_pins"] = df["suggested_pins"].fillna("")

    # Drop the prop_address_full column (no longer needed)
    df = df.drop(columns=["prop_address_full"])

    # Add hyperlink for the property_address (CookViewer link).
    # Always append ", Chicago, IL" to the search query for accurate results.
    df["property_address"] = df["property_address"].apply(
        lambda addr: (
            f'=HYPERLINK("https://maps.cookcountyil.gov/cookviewer/?search={addr}, Chicago, IL", "Click here to open CookViewer")'
            if pd.notna(addr)
            else ""
        )
    )

    # This uses three techniques to add a suggested PIN. If there is no PIN, it will say "NO PIN FOUND".
    # If there is a single 14-digit PIN, it will be a hyperlink.
    # If there are more than one PINs, it will be a comma-separated list of PINs. This is both the
    # result of joining based on pin10 and the fact that multiple pins may have the same address.
    def make_pin_hyperlink(pin_str):
        if pd.isna(pin_str):
            return "NO PIN FOUND"

        digits = re.sub(r"\D", "", pin_str)
        if len(digits) == 14:
            return f'=HYPERLINK("https://www.cookcountyassessoril.gov/pin/{digits}", "{pin_str}")'
        # This will be a list of comma separated pins
        return pin_str

    df["suggested_pins"] = df["suggested_pins"].apply(make_pin_hyperlink)

    # Create a comma separated list of matched keywords. This is derived from
    # the list called keywords.
    df = df.assign(
        matched_keywords=df["work_description"].apply(
            lambda note: ", ".join(
                [kw for kw in keywords if kw.lower() in str(note).lower()]
            )
        )
    )
    return df


def _normalize_address(addr) -> str:
    """Uppercase and collapse whitespace so that equivalent addresses compare
    equal (e.g. '123  MAIN' built with an empty street direction)."""
    if addr is None or (not isinstance(addr, str) and pd.isna(addr)):
        return ""
    return " ".join(str(addr).upper().split())


def sort_by_address(df: pd.DataFrame) -> pd.DataFrame:
    """Sort permits by street name, then street direction, then street number
    (numerically), so that permits at the same address sit next to each other
    and addresses on the same street are grouped together.

    applicant_street_address is built in organize_columns() as
    "<number> <direction> <name>" joined by single spaces (the direction may be
    empty), so splitting on the first two spaces recovers the three parts.
    """
    if df.empty:
        return df.reset_index(drop=True)

    parts = (
        df["applicant_street_address"]
        .fillna("")
        .astype(str)
        .str.split(" ", n=2, expand=True)
        .reindex(columns=[0, 1, 2])
        .fillna("")
    )
    sort_keys = pd.DataFrame(
        {
            # Rows with no address go last
            "_missing": parts[2].str.strip().eq("")
            & parts[0].str.strip().eq(""),
            "_street_name": parts[2].str.strip().str.upper(),
            "_street_dir": parts[1].str.strip().str.upper(),
            "_street_num": pd.to_numeric(
                parts[0].str.extract(r"(\d+)", expand=False), errors="coerce"
            ),
            "_street_num_raw": parts[0].str.strip().str.upper(),
            "_permit_no": df["permit_no"].fillna("").astype(str),
            "_pin": df["pin"].fillna("").astype(str),
        },
        index=df.index,
    )
    order = sort_keys.sort_values(
        by=list(sort_keys.columns), na_position="last", kind="stable"
    ).index
    return df.loc[order].reset_index(drop=True)


def assign_address_colors(addresses: pd.Series) -> list[str]:
    """Return a color label for each address, in order.

    * An address that appears only once is "black".
    * Rows that share an address are colored as a group; each successive
      duplicate group alternates "purple" -> "green" -> "purple"

    """
    normalized = addresses.apply(_normalize_address)
    counts = normalized.value_counts()

    colors = []
    group_colors: dict[str, str] = {}
    next_color = "purple"
    for addr in normalized:
        if not addr or counts[addr] < 2:
            colors.append("black")
            continue
        if addr not in group_colors:
            group_colors[addr] = next_color
            next_color = "green" if next_color == "purple" else "purple"
        colors.append(group_colors[addr])
    return colors


def split_by_address_groups(df: pd.DataFrame, n: int) -> list[pd.DataFrame]:
    """Sort df by address and split it into `n` roughly equal chunks, never
    splitting rows that share an address across two chunks. Always returns
    `n` DataFrames (some may be empty if there are few rows)."""
    df_sorted = sort_by_address(df)
    if df_sorted.empty:
        return [df_sorted.copy() for _ in range(n)]

    normalized = df_sorted["applicant_street_address"].apply(
        _normalize_address
    )
    # A new group starts wherever the address changes; blank addresses are
    # each their own group.
    group_id = (
        (normalized != normalized.shift()) | (normalized == "")
    ).cumsum()

    target = len(df_sorted) / n
    chunk_of_group = {}
    chunk, rows_so_far = 0, 0
    for gid, size in group_id.value_counts(sort=False).sort_index().items():
        # Move to the next chunk once this one has reached its share,
        # leaving the last chunk to absorb any remainder.
        if chunk < n - 1 and rows_so_far >= target * (chunk + 1):
            chunk += 1
        chunk_of_group[gid] = chunk
        rows_so_far += size

    chunk_ids = group_id.map(chunk_of_group)
    return [df_sorted[chunk_ids == i].reset_index(drop=True) for i in range(n)]


def deduplicate_permits(cursor, df, start_date, end_date):
    cursor.execute(
        """
            SELECT
                parid,
                permdt,
                amount,
                note2,   -- applicant street address
                user21,  -- applicant
                user28,  -- local permit number
                user43   -- work description
            FROM iasworld.permit
            WHERE permdt BETWEEN %(start_date)s AND %(end_date)s
        """,
        {"start_date": start_date, "end_date": end_date},
    )
    existing_permits = as_pandas(cursor)
    # Derived from PERMIT_COLUMNS: src -> iasworld_name
    workbook_to_iasworld_col_map = {
        col["src"]: col["iasworld_name"]
        for col in PERMIT_COLUMNS.values()
        if col.get("src") and col.get("iasworld_name")
    }
    iasworld_cols = list(workbook_to_iasworld_col_map.values())

    # Build a join-key DataFrame with iasworld column names and formatting.
    # Using a separate DataFrame avoids name collisions when a src name
    # equals its iasworld_name (e.g. "amount").
    join_keys = pd.DataFrame(
        {
            iasworld: df[src]
            for src, iasworld in workbook_to_iasworld_col_map.items()
        }
    )
    join_keys["amount"] = join_keys["amount"].apply(
        lambda x: decimal.Decimal("{:.2f}".format(x))
        if not pd.isnull(x)
        else x
    )
    join_keys["permdt"] = (
        pd.to_datetime(join_keys["permdt"], dayfirst=False)
        .dt.strftime("%Y-%m-%d %H:%M:%S.%f")
        .str[:-3]
    )
    join_keys["note2"] = join_keys["note2"] + ",,CHICAGO, IL"
    join_keys["user43"] = (
        join_keys["user43"]
        # Replace special characters that Smartfile removes
        .str.replace(r"""[():;+#*&'"@½]""", "", regex=True)
        # Truncate description to match Smartfile length limit
        .str.slice(0, 259)
    )

    # Antijoin: drop_duplicates on the right side ensures each row in
    # join_keys appears exactly once in the merge result.
    merged = pd.merge(
        join_keys,
        existing_permits[iasworld_cols].drop_duplicates(),
        how="left",
        on=iasworld_cols,
        indicator=True,
    )
    is_new = (merged["_merge"] == "left_only").values
    return df[is_new].reset_index(drop=True)


def gen_file_base_name(start_date, end_date):
    return f"{start_date}_to_{end_date}_chicago_"


def _col_letter(col_name: str) -> str:
    """Return the Excel column letter for a named column in PERMIT_COLUMNS."""
    return xlsxwriter.utility.xl_col_to_name(
        PERMIT_COLUMNS[col_name]["col_idx"]
    )


def _build_textjoin_errors_formula(row: int) -> str:
    """Return the TEXTJOIN formula for the Errors column at a given row
    to catch problems that will block IasWorld upload.
    """
    clauses = ", ".join(
        col_def["error_formula"](
            row, xlsxwriter.utility.xl_col_to_name(col_def["col_idx"])
        )
        for col_def in PERMIT_COLUMNS_BY_IDX
        if col_def.get("error_formula")
    )
    return f'=_xlfn.TEXTJOIN(", ", TRUE, {clauses})'


def save_xlsx_file(df, file_name, chicago_pin_universe, checked=False):
    """Write one workbook to `file_name` containing a Permits sheet and a
    Universe of Valid PINs sheet.  When `checked` is True, all Ready
    checkboxes are pre-checked in the upload file."""
    df_all = sort_by_address(df)
    address_colors = assign_address_colors(df_all["applicant_street_address"])

    print(f"  # rows: {len(df_all)}")

    workbook = xlsxwriter.Workbook(file_name)

    # Define the xlsxwriter format objects by the id of the
    # format-spec dict.
    _fmt_cache: dict[int, object] = {}

    def get_fmt(spec: dict):
        key = id(spec)
        if key not in _fmt_cache:
            _fmt_cache[key] = workbook.add_format(spec)
        return _fmt_cache[key]

    #  "Permits" sheet
    # ------------------------------------------------------------------ #

    n_data_rows = len(df_all)

    ws = workbook.add_worksheet("Permits")
    # Freeze columns A-C (Errors, Ready, PIN)
    ws.freeze_panes(1, FREEZE_COLS)

    # --- Apply column widths and default formats ---
    for col_def in PERMIT_COLUMNS_BY_IDX:
        ci = col_def["col_idx"]
        ws.set_column(ci, ci, col_def["width"], get_fmt(col_def["fmt"]))

    # --- Header row ---
    for col_def in PERMIT_COLUMNS_BY_IDX:
        ci = col_def["col_idx"]
        ws.write(0, ci, col_def["header"], get_fmt(FORMAT_BOLD))

    # --- Data rows ---
    for row_idx, (_, row_data) in enumerate(df_all.iterrows(), start=1):
        xl_row = row_idx

        for col_def in PERMIT_COLUMNS_BY_IDX:
            ci = col_def["col_idx"]
            cell_type = col_def["cell_type"]
            fmt = get_fmt(col_def["fmt"])

            # --- Computed / special cell types ---
            if cell_type == "formula":
                ws.write_formula(
                    xl_row,
                    ci,
                    _build_textjoin_errors_formula(xl_row + 1),
                    fmt,
                )
                continue

            if cell_type == "checkbox":
                ws.insert_checkbox(
                    xl_row, ci, checked, get_fmt(FORMAT_CHECKBOX)
                )
                continue

            # --- Source-value cells ---
            src = col_def["src"]
            if src is None:
                # Blank editable cells (Reviewer Name / Reviewer Notes)
                continue

            val = row_data.get(src)
            if not isinstance(val, str) and pd.isna(val):
                val = None

            if val is None:
                continue

            # Hyperlink cells (single PIN)
            if isinstance(val, str) and val.startswith("=HYPERLINK("):
                if cell_type == "suggested_pins":
                    ws.write_formula(
                        xl_row, ci, val, get_fmt(FORMAT_HYPERLINK_UNLOCKED)
                    )
                else:
                    ws.write_formula(
                        xl_row, ci, val, get_fmt(FORMAT_HYPERLINK)
                    )
                continue

            # Suggested PINs non-hyperlink (multiple PINs)
            if cell_type == "suggested_pins":
                ws.write(xl_row, ci, val, get_fmt(FORMAT_UNLOCKED_WRAP))
                continue

            # PIN: zero-pad to 14 digits
            if cell_type == "pin":
                val = str(val).zfill(14)
                ws.write(xl_row, ci, val, fmt)
                continue

            # Date: parse and write as Excel date serial
            if cell_type == "date":
                try:
                    parsed = pd.to_datetime(
                        str(val).strip(), dayfirst=False
                    ).to_pydatetime()
                    ws.write_datetime(xl_row, ci, parsed, fmt)
                except (ValueError, pd.errors.ParserError):
                    ws.write(xl_row, ci, val, fmt)
                continue

            # Address: font color flags duplicate addresses
            if cell_type == "address":
                color = address_colors[row_idx - 1]
                ws.write(
                    xl_row, ci, val, get_fmt(ADDRESS_COLOR_FORMATS[color])
                )
                continue

            # Default: plain write
            ws.write(xl_row, ci, val, fmt)

        ws.set_row(xl_row, 30)  # tall enough for 2 rows

    # Conditional formatting to produce excel colors which represent status of Permit/Pin.
    if n_data_rows > 0:
        errors_col = _col_letter("errors")
        ready_col = _col_letter("ready")
        last_col = max(cd["col_idx"] for cd in PERMIT_COLUMNS.values())
        for criteria, color in [
            (
                f'=AND(${errors_col}2="",${ready_col}2=FALSE)',
                "#FFD5A8",
            ),  # no errors, unchecked → orange
            (f'=${errors_col}2<>""', "#FFB3B3"),  # has errors → red
            (
                f'=AND(${ready_col}2=TRUE,${errors_col}2="")',
                "#B8D4E8",
            ),  # ready → blue
        ]:
            ws.conditional_format(
                1,
                0,
                n_data_rows,
                last_col,
                {
                    "type": "formula",
                    "criteria": criteria,
                    "format": workbook.add_format({"bg_color": color}),
                },
            )

        # --- Data validation
        errors_col = _col_letter("errors")
        for col_def in PERMIT_COLUMNS_BY_IDX:
            v = col_def.get("validation")
            if v is None:
                continue
            # The Ready column validation blocks checking when errors exist.
            # In the upload file all rows are pre-checked and error-free, so
            # skip it to avoid Excel resetting the checkbox state on open.
            if checked and col_def["cell_type"] == "checkbox":
                continue
            v = copy.deepcopy(v)
            show_error = v.pop("show_error", True)
            error_type = v.pop("error_type", "stop")
            ci = col_def["col_idx"]
            # Fill in {COL} and {ERRORS_COL} in validation formulas using
            # Excel column letters.
            if "value" in v and isinstance(v["value"], str):
                col_letter = xlsxwriter.utility.xl_col_to_name(ci)
                v["value"] = v["value"].format(
                    COL=col_letter,
                    ERRORS_COL=errors_col,
                )
            ws.data_validation(
                1,
                ci,
                n_data_rows,
                ci,
                {"show_error": show_error, "error_type": error_type, **v},
            )

        # --- Data autofilter
        last_col = max(cd["col_idx"] for cd in PERMIT_COLUMNS.values())
        ws.autofilter(0, 0, n_data_rows, last_col)

    # Protect sheet
    ws.protect(
        SHEET_PASSWORD,
        {
            "sheet": True,
            "select_locked_cells": True,
            "select_unlocked_cells": True,
            "format_cells": False,
            "sort": True,
            "autofilter": True,
        },
    )

    #  "Universe of Valid PINs" sheet
    # ------------------------------------------------------------------ #
    pin_str_fmt = {
        "font_name": "Arial",
        "locked": True,
        "align": "left",
        "text_wrap": False,
        "num_format": "@",
    }
    ws_pins = workbook.add_worksheet("Universe of Valid PINs")
    ws_pins.set_column(0, 0, 16, workbook.add_format(pin_str_fmt))
    ws_pins.set_column(
        1, 1, 20, workbook.add_format(pin_str_fmt)
    )  # hyphenated column
    ws_pins.write(
        0, 0, "pin", workbook.add_format({**pin_str_fmt, "bold": True})
    )
    ws_pins.write(
        0,
        1,
        "pin_hyphenated",
        workbook.add_format({**pin_str_fmt, "bold": True}),
    )
    pin_fmt_u = workbook.add_format(pin_str_fmt)
    for i, pin in enumerate(chicago_pin_universe["pin"], start=1):
        padded = str(pin).zfill(14)
        hyphenated = f"{padded[0:2]}-{padded[2:4]}-{padded[4:7]}-{padded[7:10]}-{padded[10:14]}"
        ws_pins.write(i, 0, padded, pin_fmt_u)
        ws_pins.write(i, 1, hyphenated, pin_fmt_u)
    ws_pins.protect(SHEET_PASSWORD)

    workbook.close()
    print(f"  Saved to {file_name}")


if __name__ == "__main__":
    # Parse command line arguments
    start_date, end_date, deduplicate = parse_args()

    # Set up database connection cursor to query Athena
    conn = connect(
        s3_staging_dir=os.getenv(
            "AWS_ATHENA_S3_STAGING_DIR", "s3://ccao-athena-results-us-east-1"
        ),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
    )
    cursor = conn.cursor()

    # Query for the current assessment year, which we will use to build a
    # universe of all current PINs to use for validating permit PINs. Smartfile
    # validates PINs against the current assessment year, not the date of
    # permit issue, so we need to match that logic
    print("Querying for current assessment year")
    year = get_current_assessment_year(cursor)

    pin_cache_filename = get_pin_cache_filename(year)
    if os.path.exists(pin_cache_filename):
        print(f"Loading Chicago PIN universe data from {pin_cache_filename}")
        chicago_pin_universe = pd.read_csv(
            pin_cache_filename,
            dtype={"pin": "string", "pin10": "string"},
        )
    else:
        print(f"Pulling {year} PINs from Athena")
        chicago_pin_universe = pull_existing_pins_from_athena(cursor, year)

    print(f"Downloading permits between {start_date} and {end_date}")
    permits = download_permits(start_date, end_date)
    print(f"Cleaning {len(permits)} permit{'' if len(permits) == 1 else 's'}")

    # Chicago permit data does not include city and state, but smartfile
    # expects it, so add it manually
    permits["city_state"] = "CHICAGO, IL"

    permits_expanded = expand_multi_pin_permits(permits)

    permits_formatted = format_pin(permits_expanded)

    permits_renamed = organize_columns(permits_formatted)

    permits_shortened = shorten_applicant_names(permits_renamed)

    permits_rounded = round_amount(permits_shortened)

    permits_with_links = add_address_link_and_suggested_pins(
        permits_rounded, chicago_pin_universe
    )

    if deduplicate:
        print(
            f"Number of permits prior to deduplication: {len(permits_with_links)}"
        )
        permits_final = deduplicate_permits(
            cursor, permits_with_links, start_date, end_date
        )
        print(f"Number of permits after deduplication: {len(permits_final)}")
    else:
        permits_final = permits_with_links

    upload_df, review_df = partition_permits(
        permits_final, chicago_pin_universe
    )
    print(
        f"Partition results — upload: {len(upload_df)}, review: {len(review_df)}"
    )

    output_folder = (
        datetime.today().date().strftime("formatted_permits_%Y_%m_%d")
    )
    os.makedirs(output_folder, exist_ok=True)

    base = f"{start_date}_to_{end_date}_chicago_"

    print(f"Writing upload file ({len(upload_df)} rows):")
    save_xlsx_file(
        upload_df,
        os.path.join(output_folder, f"upload_{base}permits.xlsx"),
        chicago_pin_universe,
        checked=True,
    )

    n_review_files = 3
    review_chunks = split_by_address_groups(review_df, n_review_files)
    for i, chunk in enumerate(review_chunks, start=1):
        print(
            f"Writing review file {i} of {n_review_files} ({len(chunk)} rows):"
        )
        save_xlsx_file(
            chunk,
            os.path.join(
                output_folder,
                f"review_{i}_of_{n_review_files}_{base}permits.xlsx",
            ),
            chicago_pin_universe,
            checked=False,
        )

"""
collect.cnrfc.constants
========================================================================================================================
Defines the base URL for the production CNRFC domain and catalog with expected source and shape of data for the
deterministic forecast products.  Variables should be registered in this module when they will be imported across
multiple files in collect.cnrfc.
"""

# deterministic forecast products: CSV data route, product page (metadata), and CSV layout; value columns map to their
# units and the suffix for the derived forecast/historical columns and units key (flow unsuffixed, stage '_stage'); a
# location's CSV may include any of its product's value columns; the first forecast timestep is the first 'Forecast' row
# of forecast_column when the product has one, otherwise the last blank Trend entry; timezone is the IANA zone of the
# CSV date column
DETERMINISTIC_PRODUCTS = {
    'rvf': {
        'type': 'Deterministic Forecast',
        'csv': 'graphicalRVF_csv.php',
        'page': 'graphicalRVF.php',
        'date_column': 'Valid Date/Time (Pacific)',
        'timezone': 'America/Los_Angeles',
        'value_columns': {
            'Flow (CFS)': {
                'units': 'cfs',
                'suffix': ''
            },
            'Stage (Feet)': {
                'units': 'feet',
                'suffix': '_stage'
            }
        },
        'other_columns': [
            'Issuance Date/Time (Pacific)',
            'Threshold Exceedance Status',
            'Observed/Forecast'
        ],
        'forecast_column': 'Observed/Forecast'
    },
    'inflow': {
        'type': 'Deterministic Inflow Forecast',
        'csv': 'graphicalRVF-inflows_csv.php',
        'page': 'reservoir.php',
        'date_column': 'Date/Time (Pacific Time)',
        'timezone': 'America/Los_Angeles',
        'value_columns': {
            'Flow (CFS)': {
                'units': 'cfs',
                'suffix': ''
            }
        },
        'other_columns': [],
        'forecast_column': None
    },
    'release': {
        'type': 'Deterministic Release Forecast',
        'csv': 'graphicalRelease_csv.php',
        'page': 'reservoirRelease.php',
        'date_column': 'Date/Time',
        # the CSV header names no zone; its timestamps match the Pacific-labeled inflow CSV
        'timezone': 'America/Los_Angeles',
        'value_columns': {
            'Release Flow (CFS)': {
                'units': 'cfs',
                'suffix': ''
            }
        },
        'other_columns': [],
        'forecast_column': None
    },
}

URL_BASE = 'https://www.cnrfc.noaa.gov'

# parameter codes (second header row) in the ensemble and watershed forecast CSVs (verified 2026-12-01 across all
# deterministic, hourly ensemble, and daily ensemble watershed files): flows are in kcfs (SQME is a daily mean flow),
# levels are in feet (SSTG and STGE stage, PELE water-surface elevation)
FLOW_PARAMETERS = ('QINE', 'SQIN', 'SQME')
LEVEL_PARAMETERS = ('SSTG', 'STGE', 'PELE')

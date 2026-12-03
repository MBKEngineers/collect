"""
collect.cnrfc._utils
========================================================================================================================
internal utility functions for CNRFC product requests and parsing
"""
import datetime as dt
from dateutil import parser
import io
import math
import numpy as np
import os
import pandas as pd
import requests
import zipfile
from zoneinfo import ZoneInfo

from collect.cnrfc.constants import FLOW_PARAMETERS, LEVEL_PARAMETERS
from collect.utils import utils


def _parse_pacific_time(text):
    """
    parse a CNRFC Pacific date/time ending in its PST or PDT label (e.g. 'Nov 30, 2026 at 2:30 PM PST') as a
    datetime localized to America/Los_Angeles, checking that the label agrees with the localized time

    Arguments:
        text (str): the date/time text, ending in PST or PDT
    Returns:
        (datetime.datetime): the date/time localized to America/Los_Angeles
    Raises:
        ValueError: if the text does not end in PST or PDT, names a clock time that doesn't exist in
                    America/Los_Angeles (2:00-2:59 AM when clocks spring forward), or the label does not match the
                    America/Los_Angeles time
    """
    text = text.strip()
    date_time, _, label = text.rpartition(' ')
    if label not in ('PST', 'PDT'):
        raise ValueError(f'Pacific time {text!r} does not end in PST or PDT')

    naive = parser.parse(date_time)
    result = utils.get_localized_datetime(naive, 'America/Los_Angeles')

    # a clock time skipped when clocks spring forward doesn't survive a round trip through UTC; reject it rather than
    # let either label place it
    if result.astimezone(dt.timezone.utc).astimezone(result.tzinfo).replace(tzinfo=None) != naive:
        raise ValueError(f'Pacific time {text!r} does not exist in America/Los_Angeles (clocks spring forward)')

    # the label must match the localized time; retry as the second occurrence of the repeated hour when clocks fall
    # back before rejecting
    if result.tzname() != label:
        result = result.replace(fold=1)

    if result.tzname() != label:
        raise ValueError(f'Pacific time {text!r} does not match America/Los_Angeles ({result.tzname()})')
    return result


def _downloaded_time():
    """
    the current time for an info dict's 'downloaded' entry, taken in UTC (independent of the machine's clock zone)
    and converted to America/Los_Angeles

    Returns:
        (datetime.datetime): the current time, localized to America/Los_Angeles
    """
    return dt.datetime.now(dt.timezone.utc).astimezone(ZoneInfo('America/Los_Angeles'))


def _raise_if_as_pdt(as_pdt):
    """
    reject the retired as_pdt option; CNRFC ensemble (XXXC1_hefs_csv_*.csv) and watershed (*_csv_export.zip,
    *_hefs_csv_*.zip) forecast CSV times are GMT (UTC), and as_pdt labeled them Pacific without converting them, so its
    results were 7 or 8 hours off (the deterministic single-location CSVs are Pacific, and never took as_pdt); the
    public methods keep the as_pdt argument so that a positional caller gets this error rather than having later
    arguments shift

    Arguments:
        as_pdt (bool): the caller's as_pdt argument
    Raises:
        ValueError: if as_pdt is True
    """
    if as_pdt:
        raise ValueError('as_pdt has been retired: CNRFC ensemble and watershed forecast CSV times are GMT, and as_pdt '
                         'labeled them Pacific without converting them. Use pdt_convert=True to return Pacific-'
                         'localized data.')


def _read_forecast_csv(csvdata, url, ensemble):
    """
    read a CNRFC ensemble or watershed forecast CSV, whose first header row lists each column's location code and second
    row its parameter code (e.g. QINE), into a dataframe with (location, parameter, member) MultiIndex columns;
    ensemble files repeat each location and parameter once per member, in order (members numbered from 1), and
    deterministic files have one column per location and parameter (member 'deterministic'), so both have the same
    column levels

    Arguments:
        csvdata (io.BytesIO): the CSV content
        url (str): the CSV URL, for error messages
        ensemble (bool): whether the file is an ensemble forecast (members repeat), rather than deterministic
    Returns:
        (pandas.DataFrame): the forecast values, indexed by the 'GMT' date column (not yet localized)
    Raises:
        ValueError: if the content is not a CNRFC forecast CSV (e.g. a missing file's error page), or a deterministic
                    file repeats a location and parameter
    """
    lines = csvdata.getvalue().decode('utf-8').splitlines()
    if len(lines) < 2 or lines[0].split(',')[0] != 'GMT':
        raise ValueError(f'{url} did not return a CNRFC forecast CSV (no GMT header); the file may not exist')
    locations, parameters = lines[0].split(',')[1:], lines[1].split(',')[1:]

    df = pd.read_csv(io.StringIO('\n'.join(lines[2:])), header=None, index_col=0, float_precision='high')
    df.index = pd.to_datetime(df.index)
    df.index.name = 'GMT'

    # number each location and parameter's columns in order (ensemble members); deterministic files have one column
    # per location and parameter, labeled member 'deterministic'
    counts = {}
    members = []
    for column in zip(locations, parameters):
        counts[column] = counts.get(column, 0) + 1
        members.append(counts[column])
    if not ensemble:
        if max(members, default=1) > 1:
            raise ValueError(f'{url} repeats a location and parameter: {[c for c, n in counts.items() if n > 1]}')
        members = ['deterministic'] * len(members)
    df.columns = pd.MultiIndex.from_arrays([locations, parameters, members], names=['location', 'parameter', 'member'])
    return df.astype(float)


def _apply_conversions(df, duration, acre_feet, pdt_convert):
    """
    convert flow columns from kcfs (to cfs, or acre-feet per timestep), leave level columns in feet, and localize the
    GMT index

    Arguments:
        df (pandas.DataFrame): forecast data with a 'parameter' column level (see _read_forecast_csv)
        duration (str): forecast data timestep (hourly or daily)
        acre_feet (bool): flag to convert flows to volumes
        pdt_convert (bool): flag to convert the index from UTC/GMT to America/Los_Angeles; otherwise it is localized
                            to UTC
    Returns:
        (tuple): the dataframe (index localized to UTC, or America/Los_Angeles with pdt_convert), the flow units
                 ('cfs' or 'acre-feet', or None without flow columns), and the level units ('feet', or None without
                 level columns)
    Raises:
        ValueError: if a column's parameter is neither a known flow (FLOW_PARAMETERS) nor level (LEVEL_PARAMETERS)
    """
    parameters = df.columns.get_level_values('parameter')
    unknown = sorted(set(parameters) - set(FLOW_PARAMETERS) - set(LEVEL_PARAMETERS))
    if unknown:
        raise ValueError(f'unknown CNRFC parameter codes {unknown}; expected flows {list(FLOW_PARAMETERS)} or levels '
                         f'{list(LEVEL_PARAMETERS)}')
    flow = parameters.isin(FLOW_PARAMETERS)

    # convert kcfs to cfs, or to acre-feet per timestep; levels stay in feet
    factor = 1000.0
    if acre_feet:
        factor *= {'hourly': 3600, 'daily': 24 * 3600}[duration] / 43560.0
    df = df * np.where(flow, factor, 1.0)
    units = ('acre-feet' if acre_feet else 'cfs') if flow.any() else None
    units_stage = 'feet' if (~flow).any() else None

    # the CSV times are GMT (UTC); optionally convert to Pacific
    df.index = df.index.tz_localize('UTC')
    if pdt_convert:
        df.index = df.index.tz_convert('America/Los_Angeles')
        df.index.name = 'America/Los_Angeles'

    return df, units, units_stage


def _raise_if_invalid_id(cnrfc_id, url, content):
    """
    raise a ValueError when CNRFC responds that it does not serve the requested product for a location; CNRFC
    answers "ERROR: Invalid ID Entered" (HTTP 200, or HTTP 400 for graphicalRVF_csv.php) for unknown codes and for
    codes without that product

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        url (str): the requested CNRFC URL
        content (bytes): the response content
    Raises:
        ValueError: if the response is CNRFC's invalid ID message
    """
    if b'Invalid ID Entered' in content:
        raise ValueError(f'CNRFC does not serve this forecast product for {cnrfc_id} ("Invalid ID" from {url}); '
                         'see collect.cnrfc.get_gage_group for the locations of each product')


def _find_required_tag(soup, url, what, name, attrs=None):
    """
    the first element of a CNRFC page matching name and attrs, for page parts a parser cannot do without

    Arguments:
        soup (bs4.BeautifulSoup or bs4.element.Tag): the parsed page, or the part of it to search
        url (str): the page URL, for the error message
        what (str): a description of the element, for the error message (e.g. 'ensemble product table')
        name (str): the element's tag name
        attrs (dict): the element's attributes
    Returns:
        (bs4.element.Tag): the first matching element
    Raises:
        ValueError: if no element matches (the page layout may have changed)
    """
    element = soup.find(name, attrs or {})
    if element is None:
        raise ValueError(f'{url} has no {what}; the page layout may have changed')
    return element


def _get_cnrfc_auth(url):
    """
    basic auth for CNRFC restricted site URLs; public URLs need no credentials

    NOTE: CNRFC is decommissioning the restricted site; collect.cnrfc functions request public routes. This method
    remains for restricted-site URLs until CNRFC retires the site.

    Arguments:
        url (str): the CNRFC URL to be requested
    Returns:
        (requests.auth.HTTPBasicAuth or None): credentials for restricted URLs, otherwise None
    Raises:
        NotImplementedError: if a restricted URL is requested without CNRFC credentials in the environment
    """
    if '/restricted/' not in url:
        return None

    if not os.getenv('CNRFC_USER'):
        raise NotImplementedError(''.join(['Must specify CNRFC_USER and CNRFC_PASSWORD environment',
                                           ' variables for access to restricted site.']))

    return requests.auth.HTTPBasicAuth(os.getenv('CNRFC_USER'), os.getenv('CNRFC_PASSWORD'))


def _get_cnrfc_content(url):
    """
    request page from CNRFC site, authenticating only for restricted site URLs

    Arguments:
        url (str): the CNRFC URL to be requested
    Returns:
        (bytes): the raw response body for the optionally authenticated request
    Raises:
        NotImplementedError: if a restricted site URL is requested without CNRFC credentials in the environment
        requests.exceptions.RetryError: if retries are exhausted on HTTP 5xx responses
    """
    return utils.get_session_response(url, auth=_get_cnrfc_auth(url)).content


def _get_forecast_csv(url):
    """
    return the raw contents of the forecast CSV file specified by the URL, extracted from .zip format if hosted file
    was compressed

    Arguments:
        url (str): the URL address for the specified forecast product
    Returns:
        csvdata (io.BytesIO): the forecast data as in-memory CSV
    """
    # data source
    filename = url.split('/')[-1]

    # initialize requests session with retries
    content = _get_cnrfc_content(url)

    # handle zipfiles
    if '.zip' in filename:

        # store content in memory and parse zipped file
        zipdata = io.BytesIO(content)
        zip_ref = zipfile.ZipFile(zipdata)

        # read filenames in zip archive
        csv_filename = zip_ref.namelist()[0]

        # extract CSV from zip object
        csvdata = io.BytesIO(zip_ref.read(csv_filename))
        zip_ref.close()
        zipdata.close()

    elif '.csv' in filename or '_csv' in filename:
        csvdata = io.BytesIO(content)

    return csvdata


def _default_date_string(date_string):
    """
    supply expected latest forecast datestamp or use defined date_string argument

    Arguments:
        date_string (str): date as a string in format YYYYMMDDHH
    Returns:
        date_string (str): YYYYMMDDHH string that represents the most recent forecast issuance compared to provided date
    Raises:
        ValueError
    """
    if date_string is None:
        now = dt.datetime.now(dt.timezone.utc)
        date_string = now.strftime(f'%Y%m%d{6 * math.floor(now.hour/6):02.0f}')

    # hour validation
    if date_string[-2:] not in ['00', '06', '12', '18']:
        raise ValueError('date_string must be of form %Y%m%dXX, where XX is one of 00, 06, 12, 18.')

    return date_string


def _validate_duration(duration):
    """
    Arguments:
        duration (str): single character duration code, one of D or H
    Returns:
        (str): the duration identifier used by CNRFC: 'daily' or 'hourly'
    Raises:
        ValueError: raised for invalid duration codes
    """
    if duration[0].upper() == 'D':
        return 'daily'
    elif duration[0].upper() == 'H':
        return 'hourly'
    else:
        raise ValueError('<duration> must be one of daily, hourly')


def _parse_blue_table(table_soup, url):
    """
    many CNRFC ensemble data products are stored in similarly-formatted tables; parse the HTML and return a structured
    dataframe with notes

    Arguments:
        table_soup (bs4.element.Tag): the parsed table element (or document) containing the blue-header data table
        url (str): the page URL, for error messages
    Returns:
        (tuple): tuple of pandas.DataFrame and list of string notes
    Raises:
        ValueError: if the table has no header cells, or a data row's length does not match the header (the page
                    layout may have changed)
    """
    # parse header names from table
    columns = []
    for td in table_soup.find_all('td', {'class': 'blue-background'}):
        if bool(td.text.strip()):
            columns.append(td.text.strip())

    # parse data entries from table
    rows, notes = [], []
    for tr in table_soup.find_all('tr'):
        data_cells = tr.find_all('td', {'class': 'normalText'})
        if len(data_cells) > 1:
            row = []
            for td in data_cells:
                text = td.text.strip()
                try:
                    row.append(float(text))
                except ValueError:
                    # '--' is CNRFC's missing-data marker; convert at parse time so
                    # numeric columns are inferred as float rather than object
                    row.append(float('nan') if text == '--' else text)
            rows.append(row)
        else:
            try:
                notes.append(data_cells[0].text.strip())
            except:
                pass

    # format as dataframe
    if not columns:
        raise ValueError(f'{url} has no ensemble product table header; the page layout may have changed')
    if any(len(row) != len(columns) for row in rows):
        raise ValueError(f'{url} has table rows that do not match its {len(columns)} header columns {columns}; the '
                         'page layout may have changed')
    df = pd.DataFrame(rows, columns=columns)
    return df, notes

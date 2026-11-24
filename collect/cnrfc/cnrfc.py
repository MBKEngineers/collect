"""
collect.cnrfc.cnrfc
========================================================================================================================
access CNRFC forecasts
"""
import datetime as dt
import warnings

from bs4 import BeautifulSoup
import pandas as pd

from xml.etree import ElementTree
from collect.cnrfc.constants import DETERMINISTIC_PRODUCTS, URL_BASE
from collect.utils import utils
from collect.cnrfc.ensemble_products import get_ensemble_product_issue_time
from collect.cnrfc.gages import RESERVOIR_INFLOW, RESERVOIR_LEVEL_GAGES, RIVER_FORECAST, get_watershed
from collect.cnrfc._utils import (
    _find_required_tag,
    _get_cnrfc_content,
    _get_forecast_csv,
    _parse_pacific_time,
    _raise_if_invalid_id,
    _apply_conversions,
    _downloaded_time,
    _validate_duration,
    _raise_if_as_pdt,
    _read_forecast_csv,
)


def get_gage_group(rvf=True, inflow=False, release=False, ensemble=False):
    """
    current CNRFC forecast location codes for the selected forecast products, read from the location lists behind
    the CNRFC home page map:

    https://www.cnrfc.noaa.gov/data/kml/riverFcst.xml - river forecast points (rvf)
    https://www.cnrfc.noaa.gov/data/kml/rsvrInflow.xml - reservoir inflow forecast points (inflow)
    https://www.cnrfc.noaa.gov/data/kml/rsvrRelease.xml - reservoir release forecast points (release)
    https://www.cnrfc.noaa.gov/data/kml/ensPoints.xml - ensemble forecast points (ensemble)

    Arguments:
        rvf (bool): include river forecast points, the "Forecast" and "Other" points served on graphicalRVF routes
        inflow (bool): include reservoir inflow forecast points, served on graphicalRVF-inflows routes
        release (bool): include reservoir release forecast points, served on graphicalRelease routes
        ensemble (bool): include ensemble forecast points
    Returns:
        (list): sorted, unique location codes in any of the selected groups; empty if no group is selected
    """
    groups = {'riverFcst': rvf, 'rsvrInflow': inflow, 'rsvrRelease': release, 'ensPoints': ensemble}
    gages = set()
    for name, selected in groups.items():
        if selected:
            response = utils.get_session_response(f'{URL_BASE}/data/kml/{name}.xml')
            response.raise_for_status()

            # each location is an element named for its list, e.g. <rsvrRelease id="ORDC1" ... />
            gages.update(element.get('id') for element in ElementTree.fromstring(response.content).iter(name))
    return sorted(gages)


def get_forecast_csvdata(url):
    """
    get a CNRFC forecast CSV, or the CSV inside a zipped forecast file, as an in-memory file-like object

    deprecated: use `_get_forecast_csv(url)`, which returns the same in-memory CSV; this method will be removed in a
    future version

    Arguments:
        url (str): the URL address for the forecast CSV or zipped CSV file
    Returns:
        (io.BytesIO): the forecast data as in-memory CSV
    """
    warnings.warn('get_forecast_csvdata is deprecated; use _get_forecast_csv(url)', DeprecationWarning, stacklevel=2)
    return _get_forecast_csv(url)


def _read_deterministic_csv(cnrfc_id, spec):
    """
    request and read the deterministic forecast CSV for a location, and find its first forecast timestep

    Arguments:
        cnrfc_id (str): CNRFC station id (5 letter id) (e.g. FOLC1)
        spec (dict): the forecast's routes and CSV layout, an entry in DETERMINISTIC_PRODUCTS
    Returns:
        (tuple): the CSV URL, the CSV as a dataframe indexed by its date column localized to spec['timezone'], the
                 value columns (flow and/or stage) present, and the first forecast timestep (pandas.Timestamp,
                 localized)
    Raises:
        ValueError: if CNRFC does not serve the forecast for the location ("Invalid ID"), returns no rows, changes
                    the CSV layout, lists a time that can't be placed on a daylight saving night (see below), or no
                    first forecast timestep is found

    NOTE: the CSV lists Pacific clock times without PST/PDT. When clocks fall back, a repeated 1 AM hour is read as PDT
    then PST; a single 1 AM row on that night, or a 2 AM row on the night clocks spring forward (an hour that doesn't
    exist), raises a ValueError rather than guessing, since how CNRFC writes those nights hasn't been observed yet
    """
    url = f'{URL_BASE}/{spec["csv"]}?id={cnrfc_id}'
    date_column_header = spec['date_column']

    # get forecast file from csv url; CNRFC answers "Invalid ID" when it doesn't serve this forecast for the location
    csvdata = _get_forecast_csv(url)
    _raise_if_invalid_id(cnrfc_id, url, csvdata.getvalue())

    # read historical and forecast series from CSV
    specified_dtypes = {date_column_header: str, 'Trend': str,
                        **{column: float for column in spec['value_columns']},
                        **{column: str for column in spec['other_columns']}}
    df = pd.read_csv(csvdata,
                     header=0,
                     parse_dates=True,
                     float_precision='high',
                     dtype=specified_dtypes)

    # confirm the CSV has the expected date and trend columns and at least one value column (flow and/or stage)
    value_columns = [column for column in spec['value_columns'] if column in df.columns]
    missing = [x for x in (date_column_header, 'Trend') if x not in df.columns]
    if missing or not value_columns:
        expected = [date_column_header, 'Trend', ' and/or '.join(spec['value_columns'])]
        raise ValueError(f'unexpected CSV layout from {url}: expected {expected}; columns are {list(df.columns)}')

    # CNRFC sends column headers without rows for some codes it lists without this forecast (e.g. FOLC1 on
    # graphicalRVF_csv.php)
    if df.empty:
        raise ValueError(f'CNRFC returned no forecast data for {cnrfc_id} from {url} (column headers only)')

    df.set_index(date_column_header, inplace=True)
    df.index = pd.to_datetime(df.index, format='%m/%d/%Y %I %p')

    # localize the Pacific clock times; a repeated 1 AM when clocks fall back is inferred as PDT then PST, and any
    # time that can't be placed (single 1 AM that night, or 2 AM when clocks spring forward) raises
    try:
        df.index = df.index.tz_localize(spec['timezone'], ambiguous='infer', nonexistent='raise')
    except Exception as err:
        raise ValueError(f'unable to localize the times in {url} to {spec["timezone"]} on a daylight saving night '
                         f'({err}); CNRFC lists clock times without PST/PDT') from err

    # index name 'PDT/PST' (callers select by it); the timezone is on the index
    df.index.name = 'PDT/PST'

    # first forecast timestep: the first 'Forecast' row where the CSV marks observed/forecast rows (river forecasts,
    # including stage-only locations whose Trend is always blank); otherwise Trend is null for the first historical
    # and first forecast entry, so select the forecast entry
    forecast_column = spec['forecast_column']
    if forecast_column in df.columns:
        first_ordinate = df.index[df[forecast_column].astype(str).str.strip().str.lower() == 'forecast'].min()
        first_ordinate = None if pd.isnull(first_ordinate) else first_ordinate
    else:
        first_ordinate = df.where(df['Trend'].isnull()).dropna(how='all', subset=value_columns).last_valid_index()
    if first_ordinate is None:
        raise ValueError(f'unable to find the first forecast timestep in {url}')

    return url, df, value_columns, first_ordinate


def _get_deterministic_forecast(cnrfc_id, spec, truncate_historical=False):
    """
    reads the deterministic forecast CSV for a location and converts it to a DataFrame, separating historical from
    forecast series for each value column (flow and/or stage) the CSV provides

    Arguments:
        cnrfc_id (str): CNRFC station id (5 letter id) (e.g. FOLC1)
        spec (dict): the forecast's routes and CSV layout, an entry in DETERMINISTIC_PRODUCTS
        truncate_historical (bool): flag for whether to trim historical timeseries from record
    Returns:
        (dict): dictionary result with dataframe containing forecast data and additional metadata; the dataframe
                keeps the CSV columns and adds 'forecast' and 'historical' (flow) and 'forecast_stage' and
                'historical_stage' (stage) for each value column present; info has the matching 'units' (flow)
                and 'units_stage' (stage) keys; the index is localized to America/Los_Angeles (named 'PDT/PST'),
                and the info times ('first_ordinate', 'issue_time', 'next_issue', 'downloaded') are datetimes
                localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve the forecast for the location ("Invalid ID"), returns no rows, changes
                    the CSV layout, or lists a time that can't be placed on a daylight saving night
    """
    url, df, value_columns, first_ordinate = _read_deterministic_csv(cnrfc_id, spec)

    # optional limit for start of historical data (2 days before start of forecast)
    if truncate_historical:
        start = first_ordinate - dt.timedelta(hours=49)
        mask = (df.index > start)
    else:
        mask = True

    # deterministic forecast and historical series for each value column; flow is unsuffixed, stage is '_stage'
    for column in value_columns:
        suffix = spec['value_columns'][column]['suffix']
        df[f'forecast{suffix}'] = df.loc[(df.index >= first_ordinate), column]
        df[f'historical{suffix}'] = df.loc[(df[f'forecast{suffix}'].isnull()) & mask][column]

    # additional issuance, plot-type information
    time_issued, next_issue_time, title, plot_type = _get_deterministic_forecast_meta(cnrfc_id, spec)

    return {'data': df, 'info': {'url': url,
                                 'type': spec['type'],
                                 'title': title,
                                 'plot_type': plot_type,
                                 'first_ordinate': first_ordinate.to_pydatetime(),
                                 'issue_time': time_issued,
                                 'next_issue': next_issue_time,
                                 **{f'units{spec["value_columns"][column]["suffix"]}':
                                    spec['value_columns'][column]['units'] for column in value_columns},
                                 'downloaded': _downloaded_time()}}


def _get_deterministic_forecast_meta(cnrfc_id, spec, first_ordinate=False):
    """
    Get title, plot type, and issuance times from a deterministic forecast's product page (graphicalRVF.php,
    reservoir.php, or reservoirRelease.php)

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        spec (dict): the forecast's routes and CSV layout, an entry in DETERMINISTIC_PRODUCTS
        first_ordinate (bool): flag for whether to also return the first forecast timestep, taken from the
                               deterministic forecast CSV
    Returns:
        (tuple): forecast issuance time and next issuance time, title, plot type, and the first forecast timestep if
                 first_ordinate is True; times are datetimes localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve the forecast for the location ("Invalid ID"), or an issuance time's
                    PST/PDT label does not match America/Los_Angeles
    """
    # defaults
    issue_time, next_issue_time, plot_type = None, None, None

    # request product page and parse HTML content for forecast metadata
    url = f'{URL_BASE}/{spec["page"]}?id={cnrfc_id}'
    content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    soup = BeautifulSoup(content, 'html.parser')
    title = _find_required_tag(soup, url, 'forecast title', 'font', {'class': 'head'}).text

    for td in soup.find_all('td', {'class': 'smallhead'}):
        if 'Issuance Time' in td.text:
            issue_time = _parse_pacific_time(td.next_sibling.text)
        if 'Next Issuance' in td.text:
            next_issue_time = _parse_pacific_time(td.next_sibling.text)
        if 'Plot Type' in td.text:
            plot_type = td.text.split(':')[1].strip()

    # first forecast timestep from the deterministic forecast CSV (flow or stage), localized to the CSV's zone; read
    # the CSV directly, since _get_deterministic_forecast would request this product page again
    if first_ordinate:
        forecast_start = _read_deterministic_csv(cnrfc_id, spec)[-1].to_pydatetime()
        return issue_time, next_issue_time, title, plot_type, forecast_start

    return issue_time, next_issue_time, title, plot_type


def get_river_forecast(cnrfc_id, truncate_historical=False):
    """
    deterministic river forecast (graphicalRVF_csv.php) for a river forecast point, with flow and/or stage

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code (e.g. BDBC1)
        truncate_historical (bool): flag for whether to trim historical timeseries from record
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; flow series are 'forecast' and
            'historical' and stage series are 'forecast_stage' and 'historical_stage', for the value columns the
            location provides, with matching 'units' and 'units_stage' info keys; the index is localized to
            America/Los_Angeles (named 'PDT/PST'), and the info times ('first_ordinate', 'issue_time', 'next_issue',
            'downloaded') are datetimes localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve a river forecast for the location, returns no rows
    """
    return _get_deterministic_forecast(cnrfc_id, DETERMINISTIC_PRODUCTS['rvf'], truncate_historical)


def get_inflow_forecast(cnrfc_id, truncate_historical=False):
    """
    deterministic reservoir inflow forecast (graphicalRVF-inflows_csv.php) for a reservoir inflow forecast point

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code (e.g. ORDC1)
        truncate_historical (bool): flag for whether to trim historical timeseries from record
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; flow series are 'forecast' and
            'historical'; the index is localized to America/Los_Angeles (named 'PDT/PST'), and the info times
            ('first_ordinate', 'issue_time', 'next_issue', 'downloaded') are datetimes localized to
            America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve an inflow forecast for the location, returns no rows
    """
    return _get_deterministic_forecast(cnrfc_id, DETERMINISTIC_PRODUCTS['inflow'], truncate_historical)


def get_release_forecast(cnrfc_id, truncate_historical=False):
    """
    deterministic reservoir release forecast (graphicalRelease_csv.php) for a reservoir release forecast point

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code (e.g. ORDC1)
        truncate_historical (bool): flag for whether to trim historical timeseries from record
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; release flow series are 'forecast' and
            'historical'; the index is localized to America/Los_Angeles (named 'PDT/PST'), and the info times
            ('first_ordinate', 'issue_time', 'next_issue', 'downloaded') are datetimes localized to
            America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve a release forecast for the location, returns no rows
    """
    return _get_deterministic_forecast(cnrfc_id, DETERMINISTIC_PRODUCTS['release'], truncate_historical)


def get_river_forecast_meta(cnrfc_id, first_ordinate=False):
    """
    title, plot type, and issuance times from the river forecast product page (graphicalRVF.php)

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        first_ordinate (bool): flag for whether to also return the first forecast timestep, taken from the forecast CSV
    Returns:
        (tuple): issuance time, next issuance time, title, plot type, and the first forecast timestep if requested
    Raises:
        ValueError: if CNRFC does not serve a river forecast for the location ("Invalid ID")
    """
    return _get_deterministic_forecast_meta(cnrfc_id, DETERMINISTIC_PRODUCTS['rvf'], first_ordinate)


def get_inflow_forecast_meta(cnrfc_id, first_ordinate=False):
    """
    title, plot type, and issuance times from the reservoir inflow forecast product page (reservoir.php)

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        first_ordinate (bool): flag for whether to also return the first forecast timestep, taken from the forecast CSV
    Returns:
        (tuple): issuance time, next issuance time, title, plot type, and the first forecast timestep if requested
    Raises:
        ValueError: if CNRFC does not serve an inflow forecast for the location ("Invalid ID")
    """
    return _get_deterministic_forecast_meta(cnrfc_id, DETERMINISTIC_PRODUCTS['inflow'], first_ordinate)


def get_release_forecast_meta(cnrfc_id, first_ordinate=False):
    """
    title, plot type, and issuance times from the reservoir release forecast product page (reservoirRelease.php)

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        first_ordinate (bool): flag for whether to also return the first forecast timestep, taken from the forecast CSV
    Returns:
        (tuple): issuance time, next issuance time, title, plot type, and the first forecast timestep if requested
    Raises:
        ValueError: if CNRFC does not serve a release forecast for the location ("Invalid ID")
    """
    return _get_deterministic_forecast_meta(cnrfc_id, DETERMINISTIC_PRODUCTS['release'], first_ordinate)


def _deprecated_product(cnrfc_id, release, product):
    """
    the deterministic product a deprecated get_deterministic_forecast or get_forecast_meta_deterministic call refers to

    With no product, follows the routing of the release= flag from collect 0.0.4: release=True is the reservoir
    release forecast; release=False is the reservoir inflow forecast for a reservoir inflow point (previously served
    by the restricted graphicalRVF route) and the river forecast otherwise

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        release (bool): the 0.0.4 flag for the deterministic release forecast
        product (str or None): one of 'rvf', 'inflow', or 'release', or None to use release
    Returns:
        (str): one of 'rvf', 'inflow', or 'release'
    Raises:
        ValueError: if release=True is combined with a product other than 'release'
    """
    if product is not None:
        if release and product != 'release':
            raise ValueError(f'release=True conflicts with product={product!r}; pass only product')
        return product
    if release:
        return 'release'
    return 'inflow' if cnrfc_id in RESERVOIR_INFLOW and cnrfc_id not in RIVER_FORECAST else 'rvf'


def get_deterministic_forecast(cnrfc_id, truncate_historical=False, release=False, product=None):
    """
    deterministic forecast for a location and product

    deprecated: use `get_river_forecast`, `get_inflow_forecast`, or `get_release_forecast`; this method will be
    removed in a future version

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        truncate_historical (bool): flag for whether to trim historical timeseries from record
        release (bool): flag for the reservoir release forecast, as in collect 0.0.4; with release=False and no
            product, a reservoir inflow point returns its inflow forecast and any other location its river forecast
        product (str or None): one of 'rvf' (river forecast), 'inflow' (reservoir inflow forecast), or 'release'
            (reservoir release forecast); overrides release
    Returns:
        (dict): the result of the matching get_*_forecast method (current result format: zone-aware index and info
            times)
    Raises:
        ValueError: for an unknown product, release=True with another product, or as raised by the matching
            get_*_forecast method
    """
    warnings.warn('get_deterministic_forecast is deprecated; use get_river_forecast, get_inflow_forecast, or '
                  'get_release_forecast', DeprecationWarning, stacklevel=2)
    methods = {'rvf': get_river_forecast, 'inflow': get_inflow_forecast, 'release': get_release_forecast}
    product = _deprecated_product(cnrfc_id, release, product)
    if product not in methods:
        raise ValueError(f'unknown deterministic forecast product {product!r}; choose one of {list(methods)}')
    return methods[product](cnrfc_id, truncate_historical=truncate_historical)


def get_forecast_meta_deterministic(cnrfc_id, first_ordinate=False, release=False, product=None):
    """
    title, plot type, and issuance times from a deterministic forecast product page

    deprecated: use `get_river_forecast_meta`, `get_inflow_forecast_meta`, or `get_release_forecast_meta`; this method
    will be removed in a future version

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        first_ordinate (bool): flag for whether to also return the first forecast timestep, taken from the forecast CSV
        release (bool): flag for the reservoir release forecast, as in collect 0.0.4; with release=False and no
            product, a reservoir inflow point returns its inflow forecast and any other location its river forecast
        product (str or None): one of 'rvf' (river forecast), 'inflow' (reservoir inflow forecast), or 'release'
            (reservoir release forecast); overrides release
    Returns:
        (tuple): the result of the matching get_*_forecast_meta method
    Raises:
        ValueError: for an unknown product, release=True with another product, or as raised by the matching
            get_*_forecast_meta method
    """
    warnings.warn('get_forecast_meta_deterministic is deprecated; use get_river_forecast_meta, '
                  'get_inflow_forecast_meta, or get_release_forecast_meta', DeprecationWarning, stacklevel=2)
    methods = {'rvf': get_river_forecast_meta, 'inflow': get_inflow_forecast_meta, 'release': get_release_forecast_meta}
    product = _deprecated_product(cnrfc_id, release, product)
    if product not in methods:
        raise ValueError(f'unknown deterministic forecast product {product!r}; choose one of {list(methods)}')
    return methods[product](cnrfc_id, first_ordinate=first_ordinate)


def get_ensemble_forecast(cnrfc_id, duration, acre_feet=False, pdt_convert=False, as_pdt=False):
    """
    retrieves hourly ensemble traces (short-range ensemble product 3) available at this URL pattern
    https://www.cnrfc.noaa.gov/ensembleProduct.php?id=XXXC1&prodID=3

    The csv for the latest forecast issuance is directly available at
    https://www.cnrfc.noaa.gov/csv/XXXC1_hefs_csv_XXXXX.csv. For reservoir elevation (PELE) ensembles, use
    get_elevation_ensemble_forecast

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        duration (str): forecast data timestep (hourly or daily)
        acre_feet (bool): flag to convert flows to volumes
        pdt_convert (bool): flag to convert from UTC/GMT to Pacific timezone
        as_pdt (bool): retired; raises ValueError if True (it labeled the GMT times as Pacific without converting
           them). Use pdt_convert=True
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; columns are (location, parameter,
            member) with members numbered from 1; the index is localized to UTC (named 'GMT'), or
            America/Los_Angeles with pdt_convert; 'first_ordinate' is a datetime in the index's zone, and
            'issue_time' (or None) and 'downloaded' are datetimes localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC has no such ensemble file for the location (for a location with only reservoir elevation
            ensembles, such as THLC1, the message points to get_elevation_ensemble_forecast)
    """
    _raise_if_as_pdt(as_pdt)
    return _get_ensemble_forecast(cnrfc_id, _validate_duration(duration), acre_feet, pdt_convert, elevation=False)


def get_elevation_ensemble_forecast(cnrfc_id, pdt_convert=False):
    """
    retrieves the hourly reservoir water-surface elevation (PELE) ensemble traces, in feet, for a reservoir location
    (e.g. THLC1, CLKC1; see collect.cnrfc.gages.RESERVOIR_LEVEL_GAGES) from
    https://www.cnrfc.noaa.gov/csv/XXXC1_hefs_csv_hourly_pele.csv

    CNRFC publishes elevation ensembles at an hourly timestep only. Some locations (e.g. CLKC1) also have flow
    ensembles, available from get_ensemble_forecast; others (e.g. THLC1) have elevation ensembles only

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        pdt_convert (bool): flag to convert from UTC/GMT to Pacific timezone
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; columns are (location, 'PELE', member)
            with members numbered from 1; the index is localized to UTC (named 'GMT'), or America/Los_Angeles with
            pdt_convert; info has 'units_stage' ('feet'), 'first_ordinate' is a datetime in the index's zone, and
            'issue_time' (or None) and 'downloaded' are datetimes localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC has no elevation ensemble file for the location
    """
    return _get_ensemble_forecast(cnrfc_id, 'hourly', False, pdt_convert, elevation=True)


def _get_ensemble_forecast(cnrfc_id, duration, acre_feet, pdt_convert, elevation):
    """
    read the latest ensemble forecast CSV for a location: flow ({id}_hefs_csv_{duration}.csv) or, with elevation,
    the hourly reservoir elevation file ({id}_hefs_csv_hourly_pele.csv)

    Arguments:
        cnrfc_id (str): the 5-character CNRFC forecast location code
        duration (str): validated forecast data timestep ('hourly' or 'daily'); 'hourly' for elevation
        acre_feet (bool): flag to convert flows to volumes
        pdt_convert (bool): flag to convert from UTC/GMT to Pacific timezone
        elevation (bool): read the reservoir elevation (PELE) ensemble instead of flow
    Returns:
        (dict): data and info, as described in get_ensemble_forecast and get_elevation_ensemble_forecast
    Raises:
        ValueError: if CNRFC has no such ensemble file for the location
    """
    # forecast data url; elevation ensembles are a separate '_pele' file
    url = f'{URL_BASE}/csv/{cnrfc_id}_hefs_csv_{duration}{"_pele" if elevation else ""}.csv'

    # read forecast ensemble series from CSV, with (location, parameter, member) columns
    try:
        df = _read_forecast_csv(_get_forecast_csv(url), url, ensemble=True)
    except ValueError as err:
        if not elevation and cnrfc_id in RESERVOIR_LEVEL_GAGES:
            raise ValueError(f'{err}; {cnrfc_id} has reservoir elevation ensembles, use '
                             'get_elevation_ensemble_forecast') from err
        raise

    # convert flows from kcfs (elevation stays in feet); optional timezone conversion and conversion to acre-feet
    df, units, units_stage = _apply_conversions(df, duration, acre_feet, pdt_convert)

    # issuance time CNRFC reports for the latest ensemble: the short-range peaks (product 3) or the monthly
    # probability product (product 6, the first long-range product)
    time_issued = get_ensemble_product_issue_time(cnrfc_id, {'hourly': 3, 'daily': 6}[duration])

    return {'data': df, 'info': {'url': url,
                                 'watershed': get_watershed(cnrfc_id),
                                 'type': f'{duration.title()} {"Elevation " if elevation else ""}Ensemble Forecast',
                                 'issue_time': time_issued,
                                 'first_ordinate': df.index[0].to_pydatetime(),
                                 **({'units': units} if units else {}),
                                 **({'units_stage': units_stage} if units_stage else {}),
                                 'duration': duration,
                                 'downloaded': _downloaded_time()}}


def get_monthly_reservoir_storage_summary():
    """
    Arguments:
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError

    url = f'{URL_BASE}/awipsProducts/RNORR6RSA.php'
    return {'data': None, 'info': {'url': url,
                                   'type': 'CNRFC Monthly Reservoir Storage Summary',
                                   'units': 'TAF'}}


def get_esp_trace_analysis_url(cnrfc_id,
                               interval='day',
                               value_type='mean',
                               plot_type='traces',
                               table_type='forecastInfo',
                               product_type='table',
                               date_string=None,
                               start_date_string=None,
                               end_date_string=None):
    """
    https://www.cnrfc.noaa.gov/esp_trace_analysis.php describes the menu of options for building an ensemble forecast
    product from the following options
        1. Select an HEFS Trace Location
        2. Select an Accumulation Type
        3. Select an Interval
        4. Select a Distribution Type
        5. Select a Starting Date
        6. Select an Ending Date
        7. Select a Plot Option and Generate
        8. Select a Table Option and Generate
    The base url for the user interface to do so is at https://www.cnrfc.noaa.gov/ensembleProduct.php

    Arguments:
        cnrfc_id (str): HEFS trace location
        interval (str): horizon for the product
        value_type (str): accumulation type to apply to the traces
        plot_type (str): plot option
        table_type (str): table option
        product_type (str): product format option
        date_string (str): optional forecast date as a string in format YYYYMMDD; defaults to most recent forecast date
        start_date_string (str): optional analysis start date formatted as YYYYMMDD
        end_date_string (None, str): optional analysis end date formatted as YYYYMMDD
    Returns:
        url (str): the string url for the product
    Raises:
        ValueError
    """
    url = f'{URL_BASE}/ensembleProduct.php?'

    # url query parameters
    query_args = [f'id={cnrfc_id}',
                  'prodID=8', # for "build your own"
                  f'interval={interval}',
                  f'valueType={value_type}',
                  f'plotType={plot_type}',
                  f'tableType={table_type}',
                  f'productType={product_type}']

    if any([x is not None for x in [date_string, start_date_string, end_date_string]]):
        query_args.append('dateSelection=custom')

    if date_string is not None:
        if len(date_string) != 8:
            raise ValueError(f'invalid `date_string`: {date_string}')
        query_args.append(f'date={date_string}')

    if start_date_string is not None:
        if len(start_date_string) != 8:
            raise ValueError(f'invalid `start_date_string`: {start_date_string}')
        query_args.append(f'startDate={start_date_string}')

    if end_date_string is not None:
        if len(end_date_string) != 8:
            raise ValueError(f'invalid `end_date_string`: {end_date_string}')
        query_args.append(f'endDate={end_date_string}')

    if interval not in ['day', 'week', 'month', 'period']:
        raise ValueError(f'invalid `interval`: {interval}')

    if value_type not in ['mean', 'min', 'max', 'sum']:
        raise ValueError(f'invalid `value_type`: {value_type}')

    if plot_type not in ['traces', 'probability', 'expectedValue', 'exceedance']:
        raise ValueError(f'invalid `plot_type`: {plot_type}')

    if table_type not in ['forecastInfo', 'quantiles']:
        raise ValueError(f'invalid `table_type`: {table_type}')

    if product_type not in ['table', 'plot']:
        raise ValueError(f'invalid `product_type`: {product_type}')

    # construct the URL
    url += '&'.join(query_args)
    return url


def get_rating_curve(cnrfc_id):
    """
    returns paired flow and stage data parsed from the text of CNRFC rating curve JavaScript files

    Arguments:
        cnrfc_id (str): forecast point (such as DCSC1)
    Returns:
        result (dict): query result dictionary with 'data' (list of (stage, flow) tuples) and 'info' keys
    Raises:
        ValueError: if CNRFC has no rating curve file for the location (an unknown code, or a location without a
            rating, such as a reservoir)
    """
    # retrieve data from URL; CNRFC answers an unknown code or a location without a rating with a 404 HTML page
    url = f'{URL_BASE}/data/ratings/{cnrfc_id}_rating.js'
    response = utils.get_session_response(url)

    # filter and extract flow and stage data
    flow_data = []
    stage_data = []
    for line in response.text.splitlines():
        if line.startswith('ratingFlow.push('):
            flow_data.append(float(line.split('(')[1].split(')')[0]))
        elif line.startswith('ratingStage.push('):
            stage_data.append(float(line.split('(')[1].split(')')[0]))

    if response.status_code != 200 or not flow_data or not stage_data:
        raise ValueError(f'{url} did not return a CNRFC rating curve (no ratingStage/ratingFlow values); the file may '
                         'not exist')

    # pair ratingFlow and ratingStage data
    data = list(zip(stage_data, flow_data))

    return {'data': data, 'info': {'url': url, 'cnrfc_id': cnrfc_id}}

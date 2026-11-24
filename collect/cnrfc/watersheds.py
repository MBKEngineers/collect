"""
collect.cnrfc.watersheds
========================================================================================================================
access resources provided via CNRFC's public CSV archive interface, which bundles short- and long-range single-value
(deterministic) and ensemble forecast products by watershed in a compressed CSV file
"""
import datetime as dt
import io
import os
import zipfile

import pandas as pd

from collect.cnrfc.constants import URL_BASE
from collect.cnrfc.gages import get_watershed_formatted
from collect.cnrfc._utils import (
    _apply_conversions,
    _downloaded_time,
    _default_date_string,
    _get_forecast_csv,
    _parse_pacific_time,
    _read_forecast_csv,
    _validate_duration,
    _raise_if_as_pdt,
)
from collect.utils import utils


def _get_watershed_forecast(watershed,
                            duration,
                            date_string,
                            deterministic,
                            acre_feet=False,
                            pdt_convert=False,
                            cnrfc_id=None):
    """
    helper function to download short-range (hourly) projections or long-range (daily) seasonal outlook for the
    watershed as zipped file, extract the file contents and optionally convert units and timezone information and return
    as a date/time-indexed DataFrame with additional metadata

    See https://www.cnrfc.noaa.gov/deterministicHourlyProductCSV.php
        https://www.cnrfc.noaa.gov/ensembleHourlyProductCSV.php
        https://www.cnrfc.noaa.gov/ensembleProductCSV.php

    Arguments:
        watershed (str): the forecast group identifier
        duration (str): forecast data timestep (hourly or daily)
        date_string (str): the forecast issuance date as a YYYYMMDDHH formatted string
        deterministic (bool): flag for whether to retrieve deterministic or ensemble forecast from CSV archive
        acre_feet (bool): flag to convert flows to volumes
        pdt_convert (bool): flag to convert from UTC/GMT to Pacific timezone
        cnrfc_id (str): the 5-character CNRFC forecast location code
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; the index is localized to UTC (named
            'GMT'), or America/Los_Angeles with pdt_convert; info 'issue_time' (None unless the latest cycle) and
            'downloaded' are datetimes localized to America/Los_Angeles, and 'first_ordinate' (ensemble only) is a
            datetime in the index's zone
    Raises:
        ValueError: raised when deterministic requested with duration 'daily', a combo CNRFC does not serve
        zipfile.BadZipFile: raised when zipfile throws BadZipFile or when user requests zipfile for a date/time that
            does not resolve to a valid product
    """

    duration = _validate_duration(duration)

    # deterministic forecast is only provided for hourly data
    if deterministic and duration == 'daily':
        raise ValueError("ERROR: Watershed deterministic forecasts with duration 'daily' do not exist.")

    # store original date_string
    _date_string = date_string

    # forecast datestamp prefix
    date_string = _default_date_string(date_string)

    # data source
    file_template = f'{watershed}_csv_export.zip' if deterministic else f'{watershed}_hefs_csv_{duration}.zip'
    url = f'{URL_BASE}/csv/{date_string}_{file_template}'

    # extract CSV from zip object
    if utils.get_web_status(url):
        try:
            csvdata = _get_forecast_csv(url)
        except zipfile.BadZipFile as err:
            raise zipfile.BadZipFile(f'ERROR: {url} did not return a zipfile.') from err

    # raise error if user supplied an actual date string but that forecast doesn't exist
    elif _date_string is not None:
        raise zipfile.BadZipFile(f'ERROR: {url} did not return a zipfile.')

    # try previous forecast until a valid file is found
    else:
        stamp = dt.datetime.strptime(date_string, '%Y%m%d%H')
        while not utils.get_web_status(url):
            stamp -= dt.timedelta(hours=6)
            url = f'{URL_BASE}/csv/{stamp:%Y%m%d%H}_{file_template}'
        date_string = stamp.strftime('%Y%m%d%H')
        csvdata = _get_forecast_csv(url)

    # parse forecast data from CSV, with (location, parameter, member) columns
    df = _read_forecast_csv(csvdata, url, ensemble=not deterministic)

    # filter watershed for a single forecast location, if provided (exactly; e.g. NBBC1 does not select NBBC1L)
    if cnrfc_id is not None:
        df = df.loc[:, df.columns.get_level_values('location') == cnrfc_id]
        if df.empty:
            raise ValueError(f'ERROR: {url} has no columns for location {cnrfc_id}')

    # convert flows from kcfs (levels stay in feet); optional timezone conversion and conversion to acre-feet
    df, units, units_stage = _apply_conversions(df, duration, acre_feet, pdt_convert)

    # clean up
    csvdata.close()

    # get date/time stamp from watershed forecast download page
    time_issued = get_watershed_forecast_issue_time(duration, watershed, date_string, deterministic=deterministic)

    # return data and request info
    return {
        'data': df,
        'info': {
            'url': url,
            'type': 'Deterministic Forecast' if deterministic else f'{duration.title()} Ensemble Forecast',
            'issue_time': time_issued,
            **({} if deterministic
               else {'first_ordinate': df.index[0].to_pydatetime()}),
            'watershed': watershed,
            'duration': duration,
            **({'units': units} if units else {}),
            **({'units_stage': units_stage} if units_stage else {}),
            'downloaded': _downloaded_time()
        }
    }


def get_deterministic_forecast_watershed(watershed,
                                         date_string,
                                         acre_feet=False,
                                         pdt_convert=False,
                                         as_pdt=False,
                                         cnrfc_id=None):
    """
    download the short-range hourly deterministic forecasts for an entire watershed as a zipped file, extract the file
    contents and optionally convert units and timezone information and return as a date/time-indexed DataFrame with
    additional metadata

    See https://www.cnrfc.noaa.gov/deterministicHourlyProductCSV.php

    Arguments:
        watershed (str): the string identifier for the watershed
        date_string (str): date as a string in format YYYYMMDDHH
        acre_feet (bool): flag to convert flow forecasts to volumes in acre-feet
        pdt_convert (bool): flag to convert to Pacific timezone
        as_pdt (bool): retired; raises ValueError if True (it labeled the GMT times as Pacific without converting
            them). Use pdt_convert=True
        cnrfc_id (str): optional single forecast location for filtering
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; the index is localized to UTC (named
            'GMT'), or America/Los_Angeles with pdt_convert; info 'issue_time' (None unless the latest cycle) and
            'downloaded' are datetimes localized to America/Los_Angeles
    Raises:
        zipfile.BadZipFile: raised when zipfile throws BadZipFile or when user requests zipfile for a date/time that
            does not resolve to a valid product
    """
    _raise_if_as_pdt(as_pdt)

    return _get_watershed_forecast(
        watershed,
        'hourly',
        date_string,
        deterministic=True,
        acre_feet=acre_feet,
        pdt_convert=pdt_convert,
        cnrfc_id=cnrfc_id
    )


def get_ensemble_forecast_watershed(watershed,
                                    duration,
                                    date_string,
                                    acre_feet=False,
                                    pdt_convert=False,
                                    as_pdt=False,
                                    cnrfc_id=None):
    """
    download short-range (hourly) projections or long-range (daily) seasonal outlook for the watershed as zipped file,
    extract the file contents and optionally convert units and timezone information and return as a date/time-indexed
    DataFrame with additional metadata

    See https://www.cnrfc.noaa.gov/ensembleHourlyProductCSV.php
        https://www.cnrfc.noaa.gov/ensembleProductCSV.php

    Arguments:
        watershed (str): the forecast group identifier
        duration (str): forecast data timestep (hourly or daily)
        date_string (str): the forecast issuance date as a YYYYMMDDHH formatted string
        acre_feet (bool): flag to convert flows to volumes
        pdt_convert (bool): flag to convert from UTC/GMT to Pacific timezone
        as_pdt (bool): retired; raises ValueError if True (it labeled the GMT times as Pacific without converting
                       them). Use pdt_convert=True
        cnrfc_id (str): the 5-character CNRFC forecast location code
    Returns:
        (dict): dictionary with data (dataframe) entry and info metadata dict; the index is localized to UTC (named
            'GMT'), or America/Los_Angeles with pdt_convert; info 'issue_time' (None unless the latest cycle) and
            'downloaded' are datetimes localized to America/Los_Angeles, and 'first_ordinate' is a datetime in the
            index's zone
    Raises:
        zipfile.BadZipFile: raised when zipfile throws BadZipFile or when user requests zipfile for a date/time that
            does not resolve to a valid product
    """
    _raise_if_as_pdt(as_pdt)

    return _get_watershed_forecast(
        watershed,
        duration,
        date_string,
        deterministic=False,
        acre_feet=acre_feet,
        pdt_convert=pdt_convert,
        cnrfc_id=cnrfc_id
    )


def download_watershed_file(watershed, date_string, forecast_type, duration=None, path=None, return_content=False):
    """
    download short range ensemble, deterministic forecast, and seasonal outlook for the watershed as zipped file, unzip,
    save as csv to path

    Arguments:
        watershed (str): the forecast group identifier
        date_string (str): the forecast issuance date as a YYYYMMDDHH formatted string
        forecast_type (str): one of deterministic or ensemble
        duration (str): forecast data timestep (hourly or daily); required for ensemble files, optional for
            deterministic files (hourly only)
        path (str): file name including file path
        return_content (bool): flag to include the retrieved content as io.BytesIO
    Returns:
        (path or tuple): file name including file path or a tuple of file content and the file name
    Raises:
        ValueError: raised when invalid forecast_type is provided, duration is missing for an ensemble file, or
            duration is 'daily' for a deterministic file (deterministic watershed files are hourly only)
        zipfile.BadZipFile: raised when zipfile throws BadZipFile or when user requests zipfile for a watershed, 
            forecast type and date/time that does not resolve to a valid product URL
    """
    # store original date_string
    _date_string = date_string

    # forecast datestamp prefix
    date_string = _default_date_string(date_string)

    # define URL
    url_end = ''

    if forecast_type == 'deterministic':
        # deterministic watershed files are hourly only; duration is optional
        if duration is not None and _validate_duration(duration) == 'daily':
            raise ValueError("ERROR: Watershed deterministic forecasts with duration 'daily' do not exist.")
        url_end = f'{date_string}_{watershed}_csv_export.zip'
    elif forecast_type == 'ensemble':
        if duration is None:
            raise ValueError("ERROR: duration ('hourly' or 'daily') is required for ensemble watershed files")
        duration = _validate_duration(duration)
        url_end = f'{date_string}_{watershed}_hefs_csv_{duration}.zip'
    else:
        raise ValueError("ERROR: forecast_type must be one of 'deterministic' or 'ensemble'.")

    # the CNRFC resource path to zipped watershed file
    url = f'{URL_BASE}/csv/{url_end}'

    # extract CSV from zip object
    if utils.get_web_status(url):
        try:
            csvdata = _get_forecast_csv(url)
        except zipfile.BadZipFile as err:
            raise zipfile.BadZipFile(f'ERROR: {url} did not return a zipfile.') from err

    # raise error if user supplied an actual date string but that forecast does not exist or if no csvdata returned
    else:
        raise zipfile.BadZipFile(f'ERROR: {url} did not return a zipfile.')

    # set path for case where path set to None
    if path is None:
        path = url.split('/')[-1].replace('.zip', '.csv')

    # return the in-memory file-like object containing the unzipped csv data and the filename specified in the URL
    if return_content:
        content = io.BytesIO(csvdata.read())
        content.seek(0)
        return content, path

    # write csv data to specified path
    path = path.replace('/', os.sep)
    directory = os.path.dirname(path)
    if directory != '':
        if not os.path.exists(directory):
            os.makedirs(directory)
    with open(path, 'wb') as f:
        f.write(csvdata.read())

    return path


def _parse_forecast_archive_table(url):
    """
    get the table of Forecast Group, Filename, Date/Time Last Modified and Size for deterministic and ensemble short
    and long-range forecasts for watershed groups

    Arguments:
        url (str): identifies the product page for watershed forecast products
    Returns:
        df (pandas.DataFrame): dataframe containing HTML table summarizing last forecast issuances for product page
    """
    with io.StringIO(utils.get_session_response(url).text) as text:
        df = pd.read_html(text, flavor='html5lib')[0]

    # extract the header row and assign as column names
    df.columns = df.iloc[1,:]

    # drop the invalid headers and filter to relevant columns
    df = df.drop([0, 1], axis=0).reindex()[['Forecast Group', 'Filename', 'Date/Time Last Modified', 'Size']]

    # limit frame to valid files containing size info
    return df.loc[df['Size'].str.endswith('K')]


def get_watershed_forecast_issue_time(duration, watershed, date_string=None, deterministic=False):
    """
    get "last modified" date/time stamp from CNRFC watershed ensemble product table

    Arguments:
        duration (str): one of 'daily' or 'hourly'
        watershed (str): the name of the watershed forecast group
        date_string (None or str): None for the latest forecast product or the the YYYYMMDDHH-formatted date
        deterministic (bool): flag for whether the watershed deterministic forecast is specified
    Returns:
        (datetime.datetime or None): the specified last modified date for the watershed product, localized to
            America/Los_Angeles
    """
    duration = _validate_duration(duration)

    # store original date_string
    _date_string = date_string

    # forecast datestamp prefix
    date_string = _default_date_string(date_string)

    # do not return a datetime if the provided date_string is for a past forecast issuance (this is not stored on the
    # CNRFC site)
    if _date_string is not None and _date_string != _default_date_string(None):
        return None

    if duration == 'daily':
        url = f'{URL_BASE}/ensembleProductCSV.php'

    elif duration == 'hourly':
        url = f'{URL_BASE}/ensembleHourlyProductCSV.php'

    if deterministic:
        if duration == 'daily':
            raise ValueError('Long-range (daily) deterministic product does not exist.')
        url = f'{URL_BASE}/deterministicHourlyProductCSV.php'

    # extract last-modified details and filenames from forecast product zipfile table
    table = _parse_forecast_archive_table(url)
    return _parse_pacific_time(table.loc[table['Forecast Group']==get_watershed_formatted(watershed),
                                         'Date/Time Last Modified'].values[0])


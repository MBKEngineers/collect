"""
collect.cnrfc.ensemble_products
========================================================================================================================
access CNRFC forecasts
"""
import datetime as dt
import io
import re

from bs4 import BeautifulSoup
import pandas as pd

from collect.cnrfc.constants import URL_BASE
from collect.cnrfc._utils import (
    _downloaded_time,
    _find_required_tag,
    _get_cnrfc_content,
    _parse_blue_table,
    _parse_pacific_time,
    _raise_if_invalid_id,
)


def get_ensemble_product_url(product_id, cnrfc_id, data_format=''):
    """
    return the URL for the product display

    Arguments:
        product_id (int): numeric identifier for the ensemble product
        cnrfc_id (str): forecast point (such as FOLC1)
        data_format (str): optional 'Tabular' suffix for building the ensemble product URL
    Returns:
        (str): the URL for the requested ensemble product for the specified forecast location and other optional args
    Raises:
    """
    return f'{URL_BASE}/ensembleProduct{data_format}.php?id={cnrfc_id}&prodID={product_id}'


def get_ensemble_product_issue_time(cnrfc_id, product_id, content=None):
    """
    the issuance time CNRFC reports on an ensemble product page (ensembleProduct.php); each product page has its own
    issuance time, a few minutes after its ensemble run

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
        product_id (int): numeric identifier for the ensemble product
        content (bytes): the product page content, if already requested; otherwise the page is requested
    Returns:
        (datetime.datetime or None): the issuance time, localized to America/Los_Angeles, or None if the product is not
            available for the location (its menu button is not active) or the page lists no issuance time
    Raises:
        ValueError: if CNRFC does not serve ensemble products for the location ("Invalid ID")
    """
    url = get_ensemble_product_url(product_id, cnrfc_id)
    if content is None:
        content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    soup = BeautifulSoup(content, 'html.parser')

    # pages for unavailable products still list an issuance time, but mark the product's menu button inactive
    if soup.find('button', {'class': 'active'}) is None:
        return None

    for td in soup.find_all('td', {'class': 'smallhead'}):
        if 'Issuance Time' in td.text:
            return _parse_pacific_time(td.next_sibling.text)
    return None


def _parse_data_updated(data_table, url):
    """
    the time a blue-header ensemble product table was last updated, from its 'Data Updated:' line (e.g. 'Data Updated:
    Dec 01 2026 at 8:26 AM PST'); later than the product page's issuance time

    Arguments:
        data_table (bs4.element.Tag): the product's blue-header data table
        url (str): the page URL, for error messages
    Returns:
        (datetime.datetime): the update time, localized to America/Los_Angeles
    Raises:
        ValueError: if the table has no 'Data Updated:' line, or its time does not end in a matching PST or PDT label
    """
    for td in data_table.find_all('td', {'class': 'medBlue-background'}):
        for line in td.stripped_strings:
            if line.startswith('Data Updated:'):
                return _parse_pacific_time(line.removeprefix('Data Updated:'))
    raise ValueError(f"{url} has no 'Data Updated:' line in its ensemble product table; the page layout may have "
                     'changed')


def get_ensemble_product_1(cnrfc_id):
    """
    Short-Range Ensemble Product 1; hourly timestep, 10-Day Probability Plot

    See https://www.cnrfc.noaa.gov/ensembleProduct.php?id={cnrfc_id}&prodID=1
        https://www.cnrfc.noaa.gov/images/ensembles/{cnrfc_id}.ens_boxwhisker.png
        https://www.cnrfc.noaa.gov/images/ensembles/{cnrfc_id}.ens_10day.png

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_ensemble_product_2(cnrfc_id):
    """
    Short-Range Ensemble Product 2; hourly timestep, 10-Day Accumulated Volume

    https://www.cnrfc.noaa.gov/ensembleProduct.php?id=XXXC1&prodID=2

    (alt text source: https://www.cnrfc.noaa.gov/awipsProducts/RNOWRK10D.php)

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
        (dict): data and info; info 'issue_time' (None if the product is unavailable for the location),
            'data_updated', and 'downloaded' are datetimes localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve ensemble products for the location ("Invalid ID")
    """
    url = get_ensemble_product_url(2, cnrfc_id)

    # request Ensemble Product 2 page content; CNRFC answers "Invalid ID" for locations without ensemble products
    content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    soup = BeautifulSoup(content, 'html.parser')
    data_table = _find_required_tag(soup, url, 'ensemble product table', 'table', {'style': 'standardTable'})

    # parse Tabular 10-Day Streamflow Volume Accumulation (1000s of Acre-Feet) from table
    df, notes = _parse_blue_table(data_table, url)
    df.set_index('Probability', inplace=True)

    # issuance time listed on the product page, and the time the table was last updated ('Data Updated:')
    time_issued = get_ensemble_product_issue_time(cnrfc_id, 2, content=content)
    data_updated = _parse_data_updated(data_table, url)

    return {'data': df, 'info': {'url': url,
                                 'type': 'Tabular 10-Day Streamflow Volume Accumulation',
                                 'image_url': f'{URL_BASE}/images/ensembles/{cnrfc_id}.ens_accum10day.png',
                                 'issue_time': time_issued,
                                 'data_updated': data_updated,
                                 'units': 'TAF',
                                 'downloaded': _downloaded_time()}}


def get_ensemble_product_3(cnrfc_id):
    """
    Short-Range Ensemble Product 3; hourly timestep, Hourly Peak Flow Probabilities plot

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_ensemble_product_4(cnrfc_id):
    """
    Short-Range Ensemble Product 4; hourly timestep, Threshold Plot

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_ensemble_product_5(cnrfc_id):
    """
    Short-Range Ensemble Product 5; hourly timestep, 4x5-Day Probability Plot & Tabular 5-Day Volume Accumulations

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_ensemble_product_6(cnrfc_id):
    """
    Long-Range Ensemble Product 6; daily timestep, Monthly Streamflow Volume

    Monthly exceedance volume data is presented in tabular format or plotted as a barchart at
    the ensemble product page

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
        (dict): data and info; info 'issue_time' (None if the product is unavailable for the location),
            'data_updated', and 'downloaded' are datetimes localized to America/Los_Angeles
    Raises:
        ValueError: if CNRFC does not serve ensemble products for the location ("Invalid ID")
    """
    url = get_ensemble_product_url(6, cnrfc_id)

    # request Ensemble Product 6 page content; CNRFC answers "Invalid ID" for locations without ensemble products
    content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    soup = BeautifulSoup(content, 'html.parser')
    data_table = _find_required_tag(soup, url, 'ensemble product table', 'table', {'style': 'standardTable'})

    # parse Monthly Volume Exceedance Values from table
    df, notes = _parse_blue_table(data_table, url)
    df.set_index('Prob', inplace=True)

    # parse title from the table's first title cell: the text before the first line break
    title_cell = _find_required_tag(data_table, url, 'ensemble product table title', 'td',
                                    {'class': 'medBlue-background'})
    title = str(_find_required_tag(title_cell, url, 'ensemble product table title', 'strong'))
    title = title.split('<br/>', maxsplit=1)[0].removeprefix('<strong>')

    # issuance time listed on the product page, and the time the table was last updated ('Data Updated:')
    time_issued = get_ensemble_product_issue_time(cnrfc_id, 6, content=content)
    data_updated = _parse_data_updated(data_table, url)

    return {'data': df, 'info': {'url': url,
                                 'type': title,
                                 'image_url': f'{URL_BASE}/images/ensembles/{cnrfc_id}.ens_monthly.png',
                                 'issue_time': time_issued,
                                 'data_updated': data_updated,
                                 'units': 'TAF',
                                 'notes': notes,
                                 'downloaded': _downloaded_time()}}


def _parse_trend_tabular(text):
    """
    parse the fixed-width table of a trend tabular product page (products 7 and 9, ensembleProductTabular.php) into a
    dataframe with the columns CNRFC lists for that water year; each column spans from the start of its unit label on
    the units line ('# (mm/dd/YYYY)  (kaf)  (kaf) ...') to the start of the next, and both its header text and values
    fall in that span

    NOTE: the table's columns changed partway through CNRFC's archive (a column "schema change"): older water years
    (e.g. 2022) have 90%-10% 'Exceedance' columns, while recent ones (e.g. 2027) add 'Min' and 'Max' columns, use
    'Exceed', and for product 7 drop the 'NWS Apr-Jul Forecast' column; columns are not normalized across years

    Arguments:
        text (str): the text of the page's <pre> block, including its '#' comment markers
    Returns:
        (pandas.DataFrame): one row per date line, with columns named from the header lines (e.g. 'Date (mm/dd/YYYY)',
                            'Min Exceed WY Fcst (kaf)'); values are as listed, with 'Missing' as NaN
    Raises:
        ValueError: if the page has no units line ('# (mm/dd/YYYY) ...')
    """
    lines = text.splitlines()
    units_index = next((i for i, line in enumerate(lines) if line.startswith('# (mm/dd/YYYY)')), None)
    if units_index is None:
        raise ValueError("unexpected trend tabular layout: no '# (mm/dd/YYYY)' units line")

    # column spans from the start of each unit label to the start of the next; the date column starts the line
    starts = [match.start() for match in re.finditer(r'\S+', lines[units_index])][1:]
    spans = [(0 if i == 0 else start, starts[i + 1] if i + 1 < len(starts) else None)
             for i, start in enumerate(starts)]

    # column names from the header lines: those after the last bare '#' line above the units line, through it
    header_start = next(i for i in range(units_index, -1, -1) if lines[i].strip() == '#') + 1
    header_lines = [line.replace('#', ' ') for line in lines[header_start:units_index + 1]]
    names = [' '.join(line[a:b].strip() for line in header_lines if line[a:b].strip()) for a, b in spans]

    # data rows start with a date; this skips the dashed separator and any lines after the table
    rows = [line for line in lines[units_index + 1:] if re.match(r'\s*\d{2}/\d{2}/\d{4}\b', line)]
    with io.StringIO('\n'.join(rows)) as buf:
        return pd.read_fwf(buf, colspecs=spans, header=None, names=names, na_values=['<i>Missing</i>', 'Missing'])


def get_seasonal_trend_tabular(cnrfc_id, water_year):
    """
    Long-Range Ensemble Product 7; daily timestep, Seasonal Trend Plot

    CNRFC Ensemble Product 7, includes Apr-Jul exceedance forecasts, Raw Obs Apr-Jul To Date, Raw Avg Apr-Jul To Date,
    Raw Daily Observation
    example url: https://www.cnrfc.noaa.gov/ensembleProductTabular.php?id=HLEC1&prodID=7&year=2013

    NOTE: the table's columns changed partway through CNRFC's archive (a column "schema change"), and the returned
    columns are the ones CNRFC lists for the requested water year: older years (e.g. 2022) have 90%, 75%, 50%, 25%,
    and 10% Exceedance columns and an NWS Apr-Jul Forecast column; recent years (e.g. 2027) have Min, 90%, 75%, 50%,
    25%, 10%, and Max Exceed columns and no NWS column

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
        water_year (str, int): water year for forecast
    Returns:
        (dict): data and info
    Raises:
        ValueError: if CNRFC does not serve ensemble products for the location ("Invalid ID")
    """
    url = get_ensemble_product_url(product_id=7, cnrfc_id=cnrfc_id, data_format='Tabular')
    url += f'&year={water_year}'

    assert int(water_year) >= 2011, 'Ensemble Forecast Product 7 not available before 2011'

    # retrieve from public CNRFC webpage; CNRFC answers "Invalid ID" for locations without ensemble products
    content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    text = _find_required_tag(BeautifulSoup(content, 'html.parser'), url, 'tabular data (<pre>)', 'pre').text
    result = text.replace('#', '')

    # parse fixed-width table with the columns CNRFC lists for this water year; fix spelling in older pages' headers
    df = _parse_trend_tabular(text)
    df.rename({x: x.replace('Foreacst', 'Forecast').replace('Foreacast', 'Forecast')
               for x in df.columns}, axis=1, inplace=True)

    # parse dates
    df.index = pd.to_datetime(df['Date (mm/dd/YYYY)'])
    df.index.name = 'Date'

    # parse summary from pre-table notes
    notes = result.splitlines()[:10]
    summary = {}
    for line in notes[2:]:
        if bool(line.strip()):
            k, v = line.strip().split(': ')
            summary.update({k: v.strip()})

    return {'data': df, 'info': {'url': url,
                                 'type': 'Seasonal Trend Tabular (Apr-Jul)',
                                 'title': notes[0],
                                 'summary': summary,
                                 'units': 'TAF',
                                 'downloaded': _downloaded_time()}}


def get_ensemble_product_7(cnrfc_id, water_year):
    """
    Long-Range Ensemble Product 7; daily timestep, Seasonal Trend Plot

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
        water_year (str, int): water year for forecast
    Returns:
        (dict): data and info
    """
    return get_seasonal_trend_tabular(cnrfc_id, water_year)


def get_ensemble_product_8(cnrfc_id, interval, value_type, plot_type, table_type, product_type):
    """
    Long-Range Ensemble Product 8; daily timestep, Build-Your-Own Products

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
        interval (str): URL query parameter for product interval, for example: 'month'
        value_type (str): URL query parameter for product valueType, for example: 'sum'
        plot_type (str): URL query parameter for product plotType, for example: 'probability'
        table_type (str): URL query parameter for product tableType, for example: 'forecastInfo'
        product_type (str): URL query parameter for product productType, for example: 'plot'
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_water_year_trend_tabular(cnrfc_id, water_year):
    """
    Long-Range Ensemble Product 9; daily timestep, Water Year Trend Plot
    CNRFC Ensemble Product 9, which includes WY exceedance forecasts, Raw WY To Date Observation, Raw WY To Date
    Average, Raw Daily Observation

    NOTE: the table's columns changed partway through CNRFC's archive (a column "schema change"), and the returned
    columns are the ones CNRFC lists for the requested water year: older years (e.g. 2022) have 90%, 75%, 50%, 25%,
    and 10% Exceedance columns; recent years (e.g. 2027) add Min and Max columns and use 'Exceed'

    Example url: https://www.cnrfc.noaa.gov/ensembleProductTabular.php?id=FOLC1&prodID=9&year=2027

    See also: https://www.cnrfc.noaa.gov/ensembleProductTabularCsv.php?id=FOLC1&prodID=9&year=2027 (matches the tabular
    page for recent years; for older years it pads the old columns into the new layout, e.g. 2022 values are split)

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
        water_year (str/int): water year for forecast
    Returns:
        (dict): data and info
    Raises:
        ValueError: if CNRFC does not serve ensemble products for the location ("Invalid ID")
    """
    url = get_ensemble_product_url(product_id=9, cnrfc_id=cnrfc_id, data_format='Tabular')
    url += f'&year={water_year}'

    assert int(water_year) >= 2013, 'Ensemble Forecast Product 9 not available before 2013'

    # retrieve from public CNRFC webpage; CNRFC answers "Invalid ID" for locations without ensemble products
    content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    text = _find_required_tag(BeautifulSoup(content, 'html.parser'), url, 'tabular data (<pre>)', 'pre').text
    result = text.replace('#', '')

    # parse fixed-width table with the columns CNRFC lists for this water year; fix spelling in older pages' headers
    df = _parse_trend_tabular(text)
    df.rename({x: x.replace('Foreacst', 'Forecast').replace('Foreacast', 'Forecast')
               for x in df.columns}, axis=1, inplace=True)

    # parse dates
    df.index = pd.to_datetime(df['Date (mm/dd/YYYY)'])
    df.index.name = 'Date'

    # parse summary from pre-table notes
    notes = result.splitlines()[:10]
    summary = {}
    for line in notes[2:]:
        if bool(line.strip()):
            k, v = line.strip().split(': ')
            summary.update({k: v.strip()})

    return {'data': df, 'info': {'url': url,
                                 'type': 'Water Year Trend Tabular',
                                 'title': notes[0],
                                 'summary': summary,
                                 'units': 'TAF',
                                 'downloaded': _downloaded_time()}}


def get_ensemble_product_9(cnrfc_id, water_year):
    """
    Long-Range Ensemble Product 9; daily timestep, Water Year Trend Plot

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
        water_year (str, int): water year for forecast
    Returns:
        (dict): data and info
    """
    return get_water_year_trend_tabular(cnrfc_id, water_year)


def get_ensemble_product_10(cnrfc_id):
    """
    Long-Range Ensemble Product 10; daily timestep, Tabular Monthly Volume Accumulation
    Water Year Accumulated Volume Plot - chart data available through highchart download CSV api
    Tabular Monthly Volume Accumulation

    @narlesky TO DO - recreate graphic

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        ValueError: if CNRFC does not serve ensemble products for the location ("Invalid ID")
    """
    url = get_ensemble_product_url(10, cnrfc_id)

    # request Ensemble Product 10 page content
    content = _get_cnrfc_content(url)
    _raise_if_invalid_id(cnrfc_id, url, content)
    soup = BeautifulSoup(content, 'html.parser')
    data_table = _find_required_tag(soup, url, 'ensemble product table', 'table', {'style': 'standardTable'})

    # parse Tabular 10-Day Streamflow Volume Accumulation (1000s of Acre-Feet) from table
    df, notes = _parse_blue_table(data_table, url)
    df.set_index('Probability', inplace=True)

    return {'data': df, 'info': {'url': url,
                                 'notes': notes,
                                 'type': 'Water Year Accumulated Volume Plot & Tabular Monthly Volume Accumulation',
                                 'units': 'TAF',
                                 'downloaded': _downloaded_time()}}


def get_ensemble_product_11(cnrfc_id):
    """
    Long-Range Ensemble Product 11; daily timestep, Multi-Year Accumulated Volume Plot & Tabular Monthly Volume
    Accumulation - chart data available through highchart download CSV api

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_ensemble_product_12(cnrfc_id):
    """
    Long-Range Ensemble Product 12; daily timestep, Water Year or Seasonal (Apr-Jul) Historical Flow
    Historical Flows (Water Year & Seasonal (Apr-Jul)

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError


def get_ensemble_product_13(cnrfc_id):
    """
    Long-Range Ensemble Product 13; daily timestep, Water Resources Verification

    Arguments:
        cnrfc_id (str): forecast point (such as FOLC1)
    Returns:
    Raises:
        NotImplementedError
    """
    raise NotImplementedError

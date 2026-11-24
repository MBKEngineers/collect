"""
collect.tests.test_cnrfc
============================================================
initial test suite for collect.cnrfc data access and utility functions; note: these tests require internet connection
"""
import datetime as dt
import io
import os
import re
import textwrap
import unittest
import unittest.mock
import zipfile

from bs4 import BeautifulSoup
import pandas as pd

from collect import utils
from collect.cnrfc import cnrfc, constants, ensemble_products, gages, watersheds
from collect.cnrfc import _utils


class TestCNRFC(unittest.TestCase):

    @property
    def deterministic_frame(self):
        """
        fixture for testing watershed deterministic file handling
        """
        if not hasattr(self, '_deterministic_frame'):
            text_data = io.StringIO(textwrap.dedent("""\
                GMT,CMPC1,NHGC1,MSGC1,FRGC1,EDOC1,SOSC1,MHBC1,MCNC1
                ,QINE,QINE,QINE,QINE,QINE,QINE,QINE,QINE
                2019-03-30 12:00:00,2.45972,0.70641,0.08901,0.22803,1.03512,0.71908,2.83132,2.58248
                2019-03-30 13:00:00,2.44774,0.67366,0.08901,0.21302,1.03512,0.70908,2.88032,2.56875
                2019-03-30 14:00:00,2.43568,0.67408,0.08901,0.19602,1.03011,0.71208,2.84732,2.53694
                2019-03-30 15:00:00,2.42353,0.67424,0.08901,0.22903,1.02611,0.70608,2.83132,2.52791
                2019-03-30 16:00:00,2.41129,0.67558,0.08901,0.20202,1.02211,0.70208,2.83132,2.50098
                2019-03-30 17:00:00,2.39895,0.60832,0.08901,0.21002,1.01811,0.70208,2.81431,2.4876
                2019-03-30 18:00:00,2.38652,0.64266,0.08901,0.18302,1.00911,0.69608,2.83132,2.46544
                2019-03-30 19:00:00,2.38077,0.67591,0.08701,0.20202,1.00511,0.69208,2.79831,2.45222
                2019-03-30 20:00:00,2.37473,0.67491,0.08701,0.18602,1.00111,0.69208,2.79831,2.44343
                2019-03-30 21:00:00,2.36843,0.67599,0.08601,0.19602,0.99211,0.68908,2.79831,2.42595
                2019-03-30 22:00:00,2.36185,0.67599,0.08601,0.03374,0.99211,0.68208,2.74931,2.41724
                2019-03-30 23:00:00,2.35498,0.71033,0.08601,0.19102,0.98411,0.68208,2.78231,2.40856
                2019-03-31 00:00:00,2.34785,0.67608,0.08401,0.16702,0.98011,0.67608,2.74931,2.39559
                2019-03-31 01:00:00,2.32832,0.67508,0.08401,0.19902,0.97111,0.66607,2.7163,2.38698
                2019-03-31 02:00:00,2.30886,0.67608,0.08401,0.16302,0.96311,0.65907,2.7003,2.36982
                2019-03-31 03:00:00,2.28949,0.64274,0.08401,0.19302,0.96311,0.65607,2.7163,2.36555
                2019-03-31 04:00:00,2.2702,0.6084,0.08401,0.03239,0.95511,0.66907,2.7163,2.34852
                2019-03-31 05:00:00,2.25098,0.60724,0.08401,0.17702,0.94711,0.65907,2.6843,2.34004
                2019-03-31 06:00:00,2.23185,0.64141,0.08401,0.15302,0.9261,0.65907,2.6683,2.33159
                2019-03-31 07:00:00,2.22434,0.60915,0.08401,0.16402,0.9141,0.65607,2.6843,2.31896
                2019-03-31 08:00:00,2.21675,0.5749,0.08201,0.17202,0.9141,0.66207,2.62029,2.3022
                2019-03-31 09:00:00,2.2091,0.60815,0.08201,0.15802,0.9101,0.65907,2.63629,2.2897
                2019-03-31 10:00:00,2.20137,0.64241,0.08101,0.16702,0.9141,0.65907,2.58829,2.27725
                2019-03-31 11:00:00,2.19357,0.60924,0.08101,0.16802,0.9141,0.65907,2.57229,2.26486
                2019-03-31 12:00:00,2.1857,0.57507,0.08101,0.15402,0.9101,0.65307,2.57229,2.25253
                2019-03-31 13:00:00,2.17421,0.60832,0.08101,0.15102,0.9141,0.65307,2.58829,2.23544
                2019-03-31 14:00:00,2.16274,0.64257,0.08101,0.18902,0.9101,0.65607,2.55728,2.21627
                2019-03-31 15:00:00,2.15131,0.60832,0.08101,0.03094,0.9101,0.64907,2.57229,2.20199
                2019-03-31 16:00:00,2.1399,0.54081,0.08101,0.14802,0.9061,0.64307,2.55728,2.18779
                2019-03-31 17:00:00,2.12853,0.54081,0.08101,0.03072,0.9061,0.64607,2.57229,2.16429
                2019-03-31 18:00:00,2.11718,0.57515,0.08101,0.14502,0.8981,0.64607,2.57229,2.15495
                2019-03-31 19:00:00,2.11344,0.57523,0.08101,0.15802,0.9021,0.64007,2.55728,2.13637
                2019-03-31 20:00:00,2.10957,0.57531,0.07901,0.14302,0.8981,0.64307,2.54128,2.13174
                2019-03-31 21:00:00,2.10557,0.5764,0.07901,0.16502,0.8861,0.63707,2.55728,2.12713
                2019-03-31 22:00:00,2.10143,0.63047,0.07901,0.15202,0.8901,0.62707,2.54128,2.11793
                2019-03-31 23:00:00,2.09715,0.6617,0.07901,0.13502,0.8821,0.62707,2.54128,2.11793
                2019-04-01 00:00:00,2.09274,0.64507,0.07901,0.03001,0.8781,0.61807,2.51028,2.11334
                2019-04-01 01:00:00,2.08882,0.61182,0.07701,0.02992,0.8741,0.62107,2.52628,2.10875
                2019-04-01 02:00:00,2.08483,0.51206,0.07701,0.02983,0.8701,0.61807,2.49528,2.09962
                2019-04-01 03:00:00,2.08079,0.51205,0.07701,0.02974,0.8661,0.61207,2.48028,2.09506
                2019-04-01 04:00:00,2.07668,0.51206,0.07701,0.02964,0.8621,0.61207,2.49528,2.09051
                2019-04-01 05:00:00,2.07251,0.51206,0.07701,0.02955,0.8541,0.61507,2.48028,2.08144
                2019-04-01 06:00:00,2.06829,0.51206,0.07701,0.02946,0.85109,0.62107,2.44927,2.07692
                2019-04-01 07:00:00,2.07789,0.51206,0.07701,0.13001,0.84709,0.62407,2.43427,2.0679
                2019-04-01 08:00:00,2.08712,0.51206,0.07701,0.02929,0.84709,0.63007,2.44927,2.0634
                2019-04-01 09:00:00,2.09597,0.51206,0.07701,0.13502,0.84709,0.62107,2.41927,2.04996
                2019-04-01 10:00:00,2.10444,0.50556,0.07701,0.02911,0.84709,0.63407,2.43427,2.04104
                2019-04-01 11:00:00,2.11255,0.60507,0.07601,0.02903,0.84709,0.63407,2.41927,2.02772
                2019-04-01 12:00:00,2.12029,0.63774,0.07601,0.02894,0.84709,0.62707,2.41927,2.01888
                2019-04-01 13:00:00,2.12346,0.59182,0.07601,0.11601,0.85109,0.63707,2.38927,2.00568
                2019-04-01 14:00:00,2.12662,0.55896,0.07601,0.11201,0.85109,0.63407,2.41927,1.99255
                2019-04-01 15:00:00,2.1298,0.57073,0.07401,0.12301,0.85109,0.62707,2.40427,1.98384
                2019-04-01 16:00:00,2.13297,0.5924,0.07401,0.12401,0.85109,0.63007,2.43427,1.97516
                2019-04-01 17:00:00,2.13613,0.54539,0.07401,0.12901,0.84709,0.62707,2.41927,1.96652
                2019-04-01 18:00:00,2.13929,0.53298,0.07401,0.12101,0.85109,0.63007,2.25725,1.95791
                2019-04-01 19:00:00,2.14021,0.56206,0.07301,0.10801,0.84309,0.62107,2.25725,1.95791
                2019-04-01 20:00:00,2.14111,0.56231,0.07301,0.12001,0.84309,0.62107,2.27225,1.95361
                2019-04-01 21:00:00,2.142,0.52906,0.07301,0.10601,0.83909,0.61807,2.27225,1.94932"""))
            self._deterministic_frame = pd.read_csv(text_data,
                                                    header=0,
                                                    skiprows=[1,],
                                                    nrows=60,
                                                    parse_dates=True,
                                                    index_col=0,
                                                    float_precision='high').mul(1000)
        return self._deterministic_frame

    @unittest.mock.patch.dict(os.environ, {'CNRFC_USER': 'mock_user', 'CNRFC_PASSWORD': 'mock_password'}, clear=True)
    def test_cnrfc_credentials(self):
        """
        test that CNRFC credentials are read from the CNRFC_USER and CNRFC_PASSWORD environment variables
        """
        auth = _utils._get_cnrfc_auth('https://www.cnrfc.noaa.gov/restricted/graphicalRVF_csv.php?id=FOLC1')
        self.assertEqual((auth.username, auth.password), ('mock_user', 'mock_password'))

    def test_convert_date_columns(self):
        """Ensure datetime data converted to string format"""
        test_index = self.deterministic_frame.index.strftime('%Y-%m-%d')
        self.assertEqual(test_index.tolist()[0], '2019-03-30')

    def test_validate_duration(self):
        """
        function to properly format/case hourly or daily durations
        """
        duration = 'Hourly'
        self.assertEqual(_utils._validate_duration(duration), 'hourly')

    def test_validate_duration_invalid(self):
        """
        test that invalid duration raises a ValueError
        """
        bad_input = 'monthly'
        self.assertRaises(ValueError,
                          _utils._validate_duration,
                          bad_input)

    def test_get_deterministic_forecast_watershed(self):
        """
        test watershed deterministic forecast download for North San Joaquin on a particular date;
        additional future tests to add coverage for arguments:
            - watershed
            - date_string
            - acre_feet=False
            - pdt_convert=False
            - as_pdt=False
            - cnrfc_id=None
        """
        df = watersheds.get_deterministic_forecast_watershed('N_SanJoaquin', '2019040412')['data']
        self.assertEqual(df.columns.names, ['location', 'parameter', 'member'])
        self.assertEqual(df.head(20)[('NHGC1', 'QINE', 'deterministic')].values.tolist(),
                         self.deterministic_frame.head(20)['NHGC1'].values.tolist())
        self.assertEqual(str(df.index.tz), 'UTC')

    def test_get_water_year_trend_tabular(self):
        """
        test water year trend tabular download for a past year for Folsom reservoir forecast point
        """
        df = ensemble_products.get_water_year_trend_tabular('FOLC1', '2022')['data']
        self.assertEqual(df.shape, (365, 9))

    def test_get_seasonal_trend_tabular(self):
        """
        test seasonal trend tabular download for a past year for Shasta reservoir forecast point
        """
        df = ensemble_products.get_seasonal_trend_tabular('SHDC1', 2022)['data']
        self.assertEqual(df.shape, (365, 10))

        # older layout: values keep every digit
        self.assertEqual(df.loc['2022-04-01', 'Raw Obs Apr-Jul To Date (kaf)'], 7.34)
        self.assertEqual(df.loc['2022-04-01', 'Raw Avg Apr-Jul To Date (kaf)'], 24.51)

    @staticmethod
    def _current_water_year():
        """
        the current water year (October through September, named for the year it ends)
        """
        today = dt.date.today()
        return today.year + 1 if today.month >= 10 else today.year

    def _assert_current_trend_tabular(self, result, fcst):
        """
        check a current water year trend tabular result: the recent layout's Min-Max exceedance columns, the index
        starting at the water year's first day, and exceedance values ordered Min <= 90% <= ... <= 10% <= Max
        """
        water_year = self._current_water_year()
        df = result['data']
        exceed = [f'{x} Exceed {fcst} (kaf)' for x in ['Min', '90%', '75%', '50%', '25%', '10%', 'Max']]
        self.assertEqual(df.columns[0], 'Date (mm/dd/YYYY)')
        self.assertEqual(list(df.columns[1:8]), exceed)
        self.assertEqual(df.index[0], pd.Timestamp(water_year - 1, 10, 1))
        first = df.iloc[0][exceed].astype(float).tolist()
        self.assertEqual(first, sorted(first))

    def test_get_seasonal_trend_tabular_current_water_year(self):
        """
        test product 7 for the current water year, whose page uses the recent column layout (Min and Max exceedance,
        no NWS forecast column)
        """
        result = ensemble_products.get_seasonal_trend_tabular('FOLC1', self._current_water_year())
        self._assert_current_trend_tabular(result, 'Apr-Jul Forecast')
        self.assertNotIn('NWS Apr-Jul Forecast (kaf)', result['data'].columns)

    def test_get_water_year_trend_tabular_current_water_year(self):
        """
        test product 9 for the current water year, whose page uses the recent column layout (Min and Max exceedance)
        """
        result = ensemble_products.get_water_year_trend_tabular('FOLC1', self._current_water_year())
        self._assert_current_trend_tabular(result, 'WY Fcst')

    def test__parse_trend_tabular(self):
        """
        test parsing both trend tabular layouts: names from the header lines, values from the same column spans,
        blank cells as NaN in their own column (not shifted), 'Missing' as NaN, and only date rows read
        """
        recent = (
            '\n'.join([
                '# Tabular Seasonal Trend Plot for FOLC1',
                '#',
                '#               Min       90%       75%       50%       25%       10%       Max',
                ('#               Exceed    Exceed    Exceed    Exceed    Exceed    Exceed    Exceed    Raw '
                 'Obs  Raw Avg'),
                ('#               Apr-Jul   Apr-Jul   Apr-Jul   Apr-Jul   Apr-Jul   Apr-Jul   Apr-Jul   '
                 'Apr-Jul  Apr-Jul  Raw Daily'),
                ('# Date          Forecast  Forecast  Forecast  Forecast  Forecast  Forecast  Forecast  To '
                 'Date  To Date  Observation'),
                ('# (mm/dd/YYYY)  (kaf)     (kaf)     (kaf)     (kaf)     (kaf)     (kaf)     (kaf)     '
                 '(kaf)    (kaf)    (kaf)'),
                '# ' + '-' * 113,
                ('  10/01/2026      152       485       703      1050      1730      2320      '
                 '2530                         -1.277126'),
                ('  10/02/2026      152       485       696      1050      1730      2320      '
                 '2530                          0.971915'),
                '#',
                '# ' + '-' * 113,
            ])
        )
        df = ensemble_products._parse_trend_tabular(recent)
        self.assertEqual(list(df.columns), ['Date (mm/dd/YYYY)',
                                            'Min Exceed Apr-Jul Forecast (kaf)',
                                            '90% Exceed Apr-Jul Forecast (kaf)',
                                            '75% Exceed Apr-Jul Forecast (kaf)',
                                            '50% Exceed Apr-Jul Forecast (kaf)',
                                            '25% Exceed Apr-Jul Forecast (kaf)',
                                            '10% Exceed Apr-Jul Forecast (kaf)',
                                            'Max Exceed Apr-Jul Forecast (kaf)',
                                            'Raw Obs Apr-Jul To Date (kaf)',
                                            'Raw Avg Apr-Jul To Date (kaf)',
                                            'Raw Daily Observation (kaf)'])
        self.assertEqual(df.shape, (2, 11))
        self.assertEqual(df.iloc[0, :8].tolist(), ['10/01/2026', 152, 485, 703, 1050, 1730, 2320, 2530])
        self.assertTrue(df[['Raw Obs Apr-Jul To Date (kaf)', 'Raw Avg Apr-Jul To Date (kaf)']].isna().all().all())
        self.assertEqual(df['Raw Daily Observation (kaf)'].tolist(), [-1.277126, 0.971915])

        older = (
            '\n'.join([
                '# Tabular Water Year Trend Plot for FOLC1',
                '#',
                '# Peak Water Year Volume and Date:     72.3 kaf  on  10/26/2021',
                '#',
                ('#                90%         75%         50%         25%         10%           '
                 'Raw            Raw            Raw'),
                ('#                Exceedance  Exceedance  Exceedance  Exceedance  Exceedance    WY To '
                 'Date     WY To Date     Daily'),
                ('# Date           WY Fcst     WY Fcst     WY Fcst     WY Fcst     WY Fcst       '
                 'Observation    Average        Observation'),
                ('# (mm/dd/YYYY)   (kaf)       (kaf)       (kaf)       (kaf)       (kaf)         '
                 '(kaf)          (kaf)          (kaf)'),
                '# ' + '-' * 118,
                ('  10/01/2021        1040        1200        2350        3760        5310             '
                 '-0.08          0.59       -0.083714'),
                ('  09/30/2022        Missing     Missing     Missing     Missing     Missing        '
                 '1895.97       2751.04        0.305604'),
                '#',
            ])
        )
        df = ensemble_products._parse_trend_tabular(older)
        self.assertEqual(list(df.columns), ['Date (mm/dd/YYYY)',
                                            '90% Exceedance WY Fcst (kaf)',
                                            '75% Exceedance WY Fcst (kaf)',
                                            '50% Exceedance WY Fcst (kaf)',
                                            '25% Exceedance WY Fcst (kaf)',
                                            '10% Exceedance WY Fcst (kaf)',
                                            'Raw WY To Date Observation (kaf)',
                                            'Raw WY To Date Average (kaf)',
                                            'Raw Daily Observation (kaf)'])
        self.assertEqual(df.iloc[0].tolist(), ['10/01/2021', 1040, 1200, 2350, 3760, 5310, -0.08, 0.59, -0.083714])
        self.assertTrue(df.iloc[1, 1:6].isna().all())
        self.assertEqual(df.iloc[1, 6:].tolist(), [1895.97, 2751.04, 0.305604])

        with self.assertRaisesRegex(ValueError, r'no .# \(mm/dd/YYYY\). units line'):
            ensemble_products._parse_trend_tabular('# Tabular Water Year Trend Plot for FOLC1\n#\n')

    def test_get_ensemble_forecast(self):
        """
        test for current ensemble forecast file schema, using Vernalis forecast location
        """
        result = cnrfc.get_ensemble_forecast('VNSC1', 'hourly', acre_feet=False, pdt_convert=False, as_pdt=False)
        self.assertEqual(result['data'].shape[0], 721)
        self.assertTrue(result['data'].shape[1] > 40)
        self.assertEqual(str(result['data'].index.tz), 'UTC')
        self.assertEqual(result['data'].columns.names, ['location', 'parameter', 'member'])
        self.assertEqual(result['data'].columns[0], ('VNSC1', 'QINE', 1))
        self.assertEqual(result['info']['watershed'], 'SanJoaquin')
        self.assertEqual(result['info']['units'], 'cfs')

        # info times are zone-aware datetimes: first_ordinate in the data's zone (UTC), issuance and download Pacific
        self.assertEqual(result['info']['first_ordinate'], result['data'].index[0])
        self.assertEqual(str(result['info']['first_ordinate'].tzinfo), 'UTC')
        for key in ['issue_time', 'downloaded']:
            with self.subTest(key=key):
                self.assertIsInstance(result['info'][key], dt.datetime)
                self.assertEqual(str(result['info'][key].tzinfo), 'America/Los_Angeles')

        # with pdt_convert, the data and first_ordinate are Pacific
        result = cnrfc.get_ensemble_forecast('VNSC1', 'hourly', pdt_convert=True)
        self.assertEqual(str(result['data'].index.tz), 'America/Los_Angeles')
        self.assertEqual(str(result['info']['first_ordinate'].tzinfo), 'America/Los_Angeles')

    @unittest.mock.patch('collect.cnrfc.cnrfc.get_ensemble_product_issue_time', return_value=None)
    @unittest.mock.patch('collect.cnrfc.cnrfc._get_forecast_csv')
    def test_get_ensemble_forecast_issue_time_product(self, mock_csv, mock_issue_time):
        """
        test that the ensemble issue time comes from the short-range peaks (product 3) or the monthly probability
        product (product 6) page
        """
        for duration, product_id in [('hourly', 3), ('daily', 6)]:
            with self.subTest(duration=duration):
                mock_csv.return_value = io.BytesIO(b'GMT,ORDC1,ORDC1\n,QINE,QINE\n2026-11-30 18:00:00,1.0,2.0\n')
                cnrfc.get_ensemble_forecast('ORDC1', duration)
                mock_issue_time.assert_called_with('ORDC1', product_id)

    def test_get_ensemble_product_issue_time(self):
        """
        test the issuance time reported on ensemble product pages, which is None for a product that is not available
        for the location, and the error for an unknown location
        """
        for product_id in [3, 6]:
            with self.subTest(product_id=product_id):
                issue_time = ensemble_products.get_ensemble_product_issue_time('NBBC1', product_id)
                self.assertIsInstance(issue_time, dt.datetime)
                self.assertEqual(str(issue_time.tzinfo), 'America/Los_Angeles')

        # NVRC1 has no 10-Day Accum Vol product (2); its page still lists an issuance time
        self.assertIsNone(ensemble_products.get_ensemble_product_issue_time('NVRC1', 2))

        with self.assertRaisesRegex(ValueError, r'does not serve this forecast product for ZZZZ1'):
            ensemble_products.get_ensemble_product_issue_time('ZZZZ1', 3)

    def test_as_pdt_retired(self):
        """
        test that as_pdt=True raises a ValueError pointing to pdt_convert=True before any request is made, and that the
        default as_pdt=False is accepted
        """
        methods = [
            (cnrfc.get_ensemble_forecast, ('NBBC1', 'hourly')),
            (watersheds.get_deterministic_forecast_watershed, ('FeatherYuba', None)),
            (watersheds.get_ensemble_forecast_watershed, ('FeatherYuba', 'hourly', None)),
        ]
        with (unittest.mock.patch('collect.cnrfc.cnrfc.get_ensemble_product_issue_time') as mock_issue_time,
              unittest.mock.patch('collect.cnrfc.watersheds._get_watershed_forecast') as mock_forecast):
            for method, args in methods:
                with self.subTest(method=method.__name__):
                    with self.assertRaisesRegex(ValueError, r'as_pdt has been retired.*pdt_convert=True'):
                        method(*args, as_pdt=True)
            mock_issue_time.assert_not_called()
            mock_forecast.assert_not_called()

            # the default is accepted and not passed on
            watersheds.get_ensemble_forecast_watershed('FeatherYuba', 'hourly', None, as_pdt=False)
            self.assertNotIn('as_pdt', mock_forecast.call_args.kwargs)

    def test_get_ensemble_products_invalid_id(self):
        """
        test that the parsed ensemble products raise a ValueError naming the location when CNRFC answers "Invalid ID",
        rather than failing while parsing the page
        """
        methods = [
            (ensemble_products.get_ensemble_product_2, ()),
            (ensemble_products.get_ensemble_product_6, ()),
            (ensemble_products.get_seasonal_trend_tabular, (2022,)),
            (ensemble_products.get_water_year_trend_tabular, (2022,)),
            (ensemble_products.get_ensemble_product_10, ()),
        ]
        for method, args in methods:
            with self.subTest(method=method.__name__):
                with self.assertRaisesRegex(ValueError, r'does not serve this forecast product for ZZZZ1'):
                    method('ZZZZ1', *args)

    def test_get_ensemble_product_issue_time_content(self):
        """
        test that page content already requested is parsed for the issuance time without requesting the page again
        """
        content = _utils._get_cnrfc_content(ensemble_products.get_ensemble_product_url(2, 'NBBC1'))
        with unittest.mock.patch('collect.cnrfc.ensemble_products._get_cnrfc_content') as mock_content:
            issue_time = ensemble_products.get_ensemble_product_issue_time('NBBC1', 2, content=content)
        mock_content.assert_not_called()
        self.assertEqual(issue_time, ensemble_products.get_ensemble_product_issue_time('NBBC1', 2))
        self.assertEqual(str(issue_time.tzinfo), 'America/Los_Angeles')

    def test_get_ensemble_product_1(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_1, 'ORDC1')

    def test_get_ensemble_product_3(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_3, 'ORDC1')

    def test_get_ensemble_product_4(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_4, 'ORDC1')

    def test_get_ensemble_product_5(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_5, 'ORDC1')

    @unittest.mock.patch('collect.cnrfc.ensemble_products.get_seasonal_trend_tabular')
    def test_get_ensemble_product_7(self, mock_tabular):
        """
        test that ensemble product 7 (Seasonal Trend Plot) returns the seasonal trend tabular data for the same
        forecast point and water year
        """
        result = ensemble_products.get_ensemble_product_7('SHDC1', 2022)
        mock_tabular.assert_called_once_with('SHDC1', 2022)
        self.assertIs(result, mock_tabular.return_value)

    def test_get_ensemble_product_8(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError,
                          ensemble_products.get_ensemble_product_8,
                          'ORDC1', 'month', 'sum', 'probability', 'forecastInfo', 'plot')

    @unittest.mock.patch('collect.cnrfc.ensemble_products.get_water_year_trend_tabular')
    def test_get_ensemble_product_9(self, mock_tabular):
        """
        test that ensemble product 9 (Water Year Trend Plot) returns the water year trend tabular data for the same
        forecast point and water year
        """
        result = ensemble_products.get_ensemble_product_9('FOLC1', '2022')
        mock_tabular.assert_called_once_with('FOLC1', '2022')
        self.assertIs(result, mock_tabular.return_value)

    def test_get_ensemble_product_11(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_11, 'ORDC1')

    def test_get_ensemble_product_12(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_12, 'ORDC1')

    def test_get_ensemble_product_13(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, ensemble_products.get_ensemble_product_13, 'ORDC1')

    def test_get_monthly_reservoir_storage_summary(self):
        """
        as this method is not yet implemented in the cnrfc module, it is expected to raise an error
        """
        self.assertRaises(NotImplementedError, cnrfc.get_monthly_reservoir_storage_summary)

    def test_get_rating_curve(self):
        """
        example expected output from get_rating_curve method; assertion values updated 2026-07-28
        """
        result = cnrfc.get_rating_curve('DCSC1')
        self.assertEqual(result['data'][0], (1.07, 0.82))
        self.assertEqual(result['data'][-1], (16.3, 16300.0))
        self.assertEqual(result['info']['url'], 'https://www.cnrfc.noaa.gov/data/ratings/DCSC1_rating.js')

        # unknown code, and a location without a rating curve (FOLC1, a reservoir): CNRFC answers with a 404 page
        for cnrfc_id in ['ZZZZ1', 'FOLC1']:
            with self.subTest(cnrfc_id=cnrfc_id):
                with self.assertRaisesRegex(ValueError, rf'ratings/{cnrfc_id}_rating.js did not return a CNRFC rating '
                                                        r'curve .* the file may not exist'):
                    cnrfc.get_rating_curve(cnrfc_id)

    def test_get_gage_group(self):
        """
        test that forecast location groups come from the CNRFC map location lists and combine without duplicates
        """
        river = cnrfc.get_gage_group(rvf=True, inflow=False, release=False)
        inflow = cnrfc.get_gage_group(rvf=False, inflow=True, release=False)
        release = cnrfc.get_gage_group(rvf=False, inflow=False, release=True)
        ensemble = cnrfc.get_gage_group(rvf=False, inflow=False, release=False, ensemble=True)

        # river-only, inflow-only, and release-only locations, and a location in all three groups
        self.assertIn('NMFC1', river)
        self.assertNotIn('NMFC1', inflow)
        self.assertIn('FOLC1', inflow)
        self.assertNotIn('FOLC1', river)
        self.assertIn('HAWC1', release)
        self.assertNotIn('HAWC1', inflow)
        for group in (river, inflow, release):
            self.assertIn('CLKC1', group)
        self.assertIn('ADLC1', ensemble)

        # default group is the river forecast points
        self.assertEqual(cnrfc.get_gage_group(), river)

        # multiple groups combine into a sorted union without duplicates
        combined = cnrfc.get_gage_group(rvf=True, release=True)
        self.assertEqual(combined, sorted(set(river) | set(release)))
        self.assertEqual(len(combined), len(set(combined)))
        self.assertEqual(cnrfc.get_gage_group(rvf=False, release=False), [])

    def test_gage_group_snapshots(self):
        """
        test that the static gage group snapshots in collect.cnrfc.gages match the current CNRFC location lists;
        on failure, refresh the listed constant from get_gage_group
        """
        snapshots = {'RIVER_FORECAST': {'rvf': True},
                     'RESERVOIR_INFLOW': {'inflow': True},
                     'RESERVOIR_RELEASE': {'release': True},
                     'ENSEMBLE_FORECAST': {'ensemble': True}}
        for constant, selected in snapshots.items():
            with self.subTest(constant=constant):
                flags = {'rvf': False, 'inflow': False, 'release': False, 'ensemble': False, **selected}
                live = set(cnrfc.get_gage_group(**flags))
                static = set(getattr(gages, constant))
                self.assertEqual(static, live,
                                 f'{constant} is out of date: added upstream {sorted(live - static)}, '
                                 f'removed upstream {sorted(static - live)}')

    def test_get_watershed(self):
        """
        example usage for looking up watershed group by forecast point ID
        """
        self.assertEqual(gages.get_watershed('NCOC1'), 'LowerSacramento')

        # water supply index points (ensemble points) are in the daily WSI watershed file
        for cnrfc_id in gages.WATER_SUPPLY_INDICES:
            with self.subTest(cnrfc_id=cnrfc_id):
                self.assertEqual(gages.get_watershed(cnrfc_id), 'WSI')
        self.assertEqual(gages.get_watershed_formatted('WSI'), 'Water Supply Indices')

    def test_get_watershed_formatted(self):
        """
        test display labels for watershed groups, which match the Forecast Group names in CNRFC's archive tables,
        and that unknown watershed identifiers are returned unchanged
        """
        for watershed, label in [('klamath', 'Klamath'),
                                 ('N_SanJoaquin', 'North San Joaquin'),
                                 ('SanDiego_Inland', 'San Diego/Inland'),
                                 ('Tulare', 'Tulare')]:
            with self.subTest(watershed=watershed):
                self.assertEqual(gages.get_watershed_formatted(watershed), label)
        self.assertEqual(gages.get_watershed_formatted('NotAWatershed'), 'NotAWatershed')

        # every forecast location's watershed group has a display label
        for watershed in sorted({gages.get_watershed(cnrfc_id) for cnrfc_id in gages.ALL}):
            with self.subTest(watershed=watershed):
                self.assertNotEqual(gages.get_watershed_formatted(watershed), '')

    def test_get_inflow_forecast_meta(self):
        """
        test for predicted response with get_inflow_forecast_meta for Oroville forecast point
        """
        result = cnrfc.get_inflow_forecast_meta('ORDC1', first_ordinate=False)
        self.assertIsInstance(result[0], (dt.date, dt.datetime))
        self.assertIsInstance(result[1], (dt.date, dt.datetime))
        self.assertEqual(result[2], 'FEATHER RIVER - LAKE OROVILLE (ORDC1)')
        self.assertEqual(result[3], 'Impaired Inflows')

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_forecast_meta_product_pages(self):
        """
        test metadata from the river (graphicalRVF.php), reservoir inflow (reservoir.php), and reservoir release
        (reservoirRelease.php) product pages
        """
        # river and inflow forecasts at the same location have different titles
        river = cnrfc.get_river_forecast_meta('BDBC1')
        self.assertEqual(river[2], 'SACRAMENTO RIVER - BEND BRIDGE (BDBC1)')
        inflow = cnrfc.get_inflow_forecast_meta('BDBC1')
        self.assertEqual(inflow[2], 'SACRAMENTO RIVER - BEND BRIDGE LOCAL FLOW (BDBC1)')
        self.assertEqual(inflow[3], 'Impaired Inflows')

        # release metadata is available from the product page
        release = cnrfc.get_release_forecast_meta('ORDC1')
        self.assertIsInstance(release[0], dt.datetime)
        self.assertIsInstance(release[1], dt.datetime)
        self.assertEqual(release[2], 'FEATHER RIVER - LAKE OROVILLE (ORDC1)')

    @staticmethod
    def _tabular_first_ordinate(route, cnrfc_id):
        """
        first forecast timestep listed in a CNRFC tabular data page, e.g. graphicalRVF-inflows_tabular.php, whose times
        are Pacific
        """
        url = f'https://www.cnrfc.noaa.gov/{route}_tabular.php?id={cnrfc_id}'
        data = BeautifulSoup(utils.get_session_response(url).content, 'html.parser').find('pre').text.split('\n')
        first = dt.datetime.strptime(data[data.index('# FORECAST') + 4].strip()[:16], '%m/%d/%Y %I %p')
        return utils.get_localized_datetime(first, 'America/Los_Angeles')

    def _assert_first_ordinate_matches(self, route, cnrfc_id, meta_method):
        """
        compare the first forecast timestep from the forecast CSV with the tabular data page
        """
        csv_first = meta_method(cnrfc_id, first_ordinate=True)[-1]
        self.assertEqual(str(csv_first.tzinfo), 'America/Los_Angeles')
        self.assertEqual(csv_first, self._tabular_first_ordinate(route, cnrfc_id))

    def test_get_forecast_meta_first_ordinate_requests(self):
        """
        test that the meta methods with first_ordinate=True request the product page and the forecast CSV once each
        """
        with (unittest.mock.patch('collect.cnrfc.cnrfc._get_cnrfc_content',
                                  wraps=cnrfc._get_cnrfc_content) as mock_page,
              unittest.mock.patch('collect.cnrfc.cnrfc._get_forecast_csv',
                                  wraps=cnrfc._get_forecast_csv) as mock_csv):
            result = cnrfc.get_inflow_forecast_meta('ORDC1', first_ordinate=True)
        mock_page.assert_called_once_with('https://www.cnrfc.noaa.gov/reservoir.php?id=ORDC1')
        mock_csv.assert_called_once_with('https://www.cnrfc.noaa.gov/graphicalRVF-inflows_csv.php?id=ORDC1')
        self.assertEqual(str(result[-1].tzinfo), 'America/Los_Angeles')

    def test_first_ordinate_river(self):
        """
        test that the first forecast timestep from the river forecast CSV matches graphicalRVF_tabular.php
        """
        for cnrfc_id in ['VWBC1', 'VNSC1', 'TISC1']:
            with self.subTest(cnrfc_id=cnrfc_id):
                self._assert_first_ordinate_matches('graphicalRVF', cnrfc_id, cnrfc.get_river_forecast_meta)

    def test_first_ordinate_inflow(self):
        """
        test that the first forecast timestep from the reservoir inflow forecast CSV matches
        graphicalRVF-inflows_tabular.php
        """
        for cnrfc_id in ['ORDC1', 'FOLC1', 'CFWC1', 'NBBC1']:
            with self.subTest(cnrfc_id=cnrfc_id):
                self._assert_first_ordinate_matches('graphicalRVF-inflows', cnrfc_id, cnrfc.get_inflow_forecast_meta)
        with self.subTest(cnrfc_id='BDBC1'):
            self._assert_first_ordinate_matches('graphicalRVF-inflows', 'BDBC1', cnrfc.get_inflow_forecast_meta)

    @unittest.expectedFailure
    def test_first_ordinate_release(self):
        """
        test that the first forecast timestep from the reservoir release forecast CSV matches
        graphicalRelease_tabular.php; expected to fail while graphicalRelease_tabular.php returns HTTP 500 upstream
        (since at least 2026-11-24); meanwhile test_get_release_forecast_times_are_pacific checks the release first
        timestep against the inflow CSV, which test_first_ordinate_inflow checks against its tabular page
        """
        for cnrfc_id in ['COYC1', 'NBBC1', 'ORDC1', 'PFTC1', 'EXQC1']:
            with self.subTest(cnrfc_id=cnrfc_id):
                self._assert_first_ordinate_matches('graphicalRelease', cnrfc_id, cnrfc.get_release_forecast_meta)

    def test_get_ensemble_product_2(self):
        """
        test for the expected format of ensemble produce #2
        """
        result = ensemble_products.get_ensemble_product_2('BDBC1')
        self.assertEqual(result['info']['type'], 'Tabular 10-Day Streamflow Volume Accumulation')
        self.assertEqual(result['info']['units'], 'TAF')
        self.assertEqual(result['data'].shape, (6, 10))
        self.assertEqual(result['data'].index.tolist(),
                         ['10%', '25%', '50%(Median)', '75%', '90%', 'CNRFCDeterministic Forecast'])

        # issuance time from the product page ('Issuance Time:'), not the table's 'Data Updated:' line
        issue_time = ensemble_products.get_ensemble_product_issue_time('BDBC1', 2)
        self.assertEqual(result['info']['issue_time'], issue_time)

        # the table's 'Data Updated:' time, at or after issuance
        self.assertGreaterEqual(result['info']['data_updated'], result['info']['issue_time'])

    def test_get_watershed_forecast_issue_time(self):
        # test for the long range ensemble product
        self.assertIsInstance(watersheds.get_watershed_forecast_issue_time('daily',
                                                                      'North Coast',
                                                                      date_string=None,
                                                                      deterministic=False), dt.datetime)

        # test for the hourly deterministic product
        self.assertIsInstance(watersheds.get_watershed_forecast_issue_time('hourly',
                                                                      'North Coast',
                                                                      date_string=None,
                                                                      deterministic=True), dt.datetime)

        # the value None is returned for a specified forecast issuance in the past
        self.assertIsNone(watersheds.get_watershed_forecast_issue_time('daily',
                                                                  'North Coast',
                                                                  date_string='2023010112',
                                                                  deterministic=False))

    def test__parse_forecast_archive_table(self):
        """
        test the watershed forecast archive tables (latest zipped CSV per watershed group) for the ensemble and
        deterministic product pages; the hourly tables' Forecast Group names must match get_watershed_formatted labels,
        which get_watershed_forecast_issue_time uses to find a watershed's row
        """
        labels = {gages.get_watershed_formatted(watershed) for watershed in
                  ['klamath', 'NorthCoast', 'RussianNapa', 'UpperSacramento', 'FeatherYuba', 'CachePutah', 'american',
                   'LowerSacramento', 'CentralCoast', 'SouthernCalifornia', 'Tulare', 'SanJoaquin', 'N_SanJoaquin',
                   'EastSierra', 'Humboldt', 'SalinasPajaro', 'SouthBay', 'SanDiego_Inland']}
        for page, suffix in [('ensembleProductCSV.php', '_hefs_csv_daily.zip'),
                             ('ensembleHourlyProductCSV.php', '_hefs_csv_hourly.zip'),
                             ('deterministicHourlyProductCSV.php', '_csv_export.zip')]:
            with self.subTest(page=page):
                df = watersheds._parse_forecast_archive_table(f'{constants.URL_BASE}/{page}')
                self.assertEqual(list(df.columns), ['Forecast Group', 'Filename', 'Date/Time Last Modified', 'Size'])
                self.assertGreater(len(df), 0)
                self.assertTrue(df['Filename'].str.endswith(suffix).all())
                self.assertTrue(df['Size'].str.endswith('K').all())
                if 'Hourly' in page:
                    unlabeled = sorted(set(df['Forecast Group']) - labels)
                    self.assertEqual(unlabeled, [],
                                     f'Forecast Groups without a get_watershed_formatted label: {unlabeled}')

    def test__default_date_string(self):
        """
        test that the default forecast cycle is the latest 6-hour UTC cycle, whatever the machine's timezone, and that
        provided date strings are validated
        """
        def utc_cycle():
            now = dt.datetime.now(dt.timezone.utc)
            return now.replace(hour=6 * (now.hour // 6)).strftime('%Y%m%d%H')

        # bracket the call so a cycle boundary between the calls can't fail the test
        before = utc_cycle()
        result = _utils._default_date_string(None)
        self.assertIn(result, {before, utc_cycle()})
        result_dt = dt.datetime.strptime(result, '%Y%m%d%H')
        self.assertIsInstance(result, str)
        self.assertIsInstance(result_dt, dt.datetime)
        self.assertIn(result_dt.hour, [0, 6, 12, 18])
        self.assertEqual(_utils._default_date_string('2023112818'), '2023112818')
        self.assertRaises(ValueError, _utils._default_date_string, '2023112805')

    def test_get_ensemble_product_url(self):
        self.assertEqual(ensemble_products.get_ensemble_product_url(1, 'VNSC1', data_format=''),
                         'https://www.cnrfc.noaa.gov/ensembleProduct.php?id=VNSC1&prodID=1')
        self.assertEqual(ensemble_products.get_ensemble_product_url(3, 'VNSC1', data_format=''),
                         'https://www.cnrfc.noaa.gov/ensembleProduct.php?id=VNSC1&prodID=3')
        self.assertEqual(ensemble_products.get_ensemble_product_url(7, 'SHDC1', data_format='Tabular'),
                        'https://www.cnrfc.noaa.gov/ensembleProductTabular.php?id=SHDC1&prodID=7')

    def test_get_ensemble_product_6(self):
        """
        test download and parsing of monthly probability rainbow barchart plot for Shasta location
        """
        result = ensemble_products.get_ensemble_product_6('SHDC1')
        self.assertEqual(result['data'].shape, (7, 12))
        self.assertEqual(result['data'].index.tolist(), ['10%', '25%', '50%', '75%', '90%', 'Mean', '%Mean'])
        self.assertEqual(result['info']['url'], 'https://www.cnrfc.noaa.gov/ensembleProduct.php?id=SHDC1&prodID=6')
        self.assertEqual(result['info']['type'], 'Monthly Streamflow Volume (1000s of Acre-Feet)')
        self.assertEqual(result['info']['units'], 'TAF')

        # issuance time from the product page ('Issuance Time:'), not the table's 'Data Updated:' line
        issue_time = ensemble_products.get_ensemble_product_issue_time('SHDC1', 6)
        self.assertEqual(result['info']['issue_time'], issue_time)

        # the table's 'Data Updated:' time, at or after issuance
        self.assertGreaterEqual(result['info']['data_updated'], result['info']['issue_time'])

    def test_get_ensemble_product_10(self):
        """
        test download and parsing of water year accumulated volume plot for Shasta location
        """
        result = ensemble_products.get_ensemble_product_10('SHDC1')
        self.assertEqual(result['data'].shape, (5, 12))
        self.assertEqual(result['data'].index.tolist(), ['10%', '25%', '50%(Median)', '75%', '90%'])
        self.assertEqual(result['info']['url'], 'https://www.cnrfc.noaa.gov/ensembleProduct.php?id=SHDC1&prodID=10')
        self.assertEqual(result['info']['type'],
            'Water Year Accumulated Volume Plot & Tabular Monthly Volume Accumulation')
        self.assertEqual(result['info']['units'], 'TAF')

    def test_page_layout_changes_raise(self):
        """
        test that the page parsers raise a ValueError naming the URL and the missing part when a CNRFC page lacks an
        element they need (instead of IndexError, NameError, or AttributeError)
        """
        empty = b'<html><body><p>nothing here</p></body></html>'
        table = (b'<table style="standardTable"><tr><td class="blue-background">Prob</td>'
                 b'<td class="blue-background">Oct</td></tr>'
                 b'<tr><td class="normalText">90%</td><td class="normalText">1.0</td></tr></table>')
        cases = [
            (ensemble_products.get_ensemble_product_2, ('FOLC1',), empty, 'has no ensemble product table;'),
            (ensemble_products.get_ensemble_product_6, ('FOLC1',), empty, 'has no ensemble product table;'),
            (ensemble_products.get_ensemble_product_10, ('FOLC1',), empty, 'has no ensemble product table;'),
            (ensemble_products.get_ensemble_product_6, ('FOLC1',), table, 'has no ensemble product table title;'),
            (ensemble_products.get_seasonal_trend_tabular, ('FOLC1', 2022), empty, r'has no tabular data \(<pre>\);'),
            (ensemble_products.get_water_year_trend_tabular, ('FOLC1', 2022), empty, r'has no tabular data \(<pre>\);'),
        ]
        for method, args, content, message in cases:
            with self.subTest(method=method.__name__, content=content[:20]):
                with unittest.mock.patch('collect.cnrfc.ensemble_products._get_cnrfc_content', return_value=content):
                    with self.assertRaisesRegex(ValueError, rf'ensembleProduct.*{message} the page layout may have'):
                        method(*args)

        with unittest.mock.patch('collect.cnrfc.cnrfc._get_cnrfc_content', return_value=empty):
            with self.assertRaisesRegex(ValueError, r'graphicalRVF.php\?id=FOLC1 has no forecast title;'):
                cnrfc.get_river_forecast_meta('FOLC1')

        soup = BeautifulSoup(table, 'html.parser')
        with self.assertRaisesRegex(ValueError, r"test.html has no 'Data Updated:' line"):
            ensemble_products._parse_data_updated(soup, 'test.html')
        with self.assertRaisesRegex(ValueError, r'test.html has no ensemble product table header;'):
            _utils._parse_blue_table(BeautifulSoup(b'<table><tr><td class="normalText">1</td></tr></table>',
                                                   'html.parser'), 'test.html')
        with self.assertRaisesRegex(ValueError, r'test.html has table rows that do not match its 2 header columns'):
            _utils._parse_blue_table(BeautifulSoup(table.replace(b'1.0</td>', b'1.0</td><td class="normalText">2</td>'),
                                                   'html.parser'), 'test.html')

    def test__parse_blue_table(self):
        """
        test the processing of included data table for monthly summary associated with ensemble products like 2, 10, etc
        """
        table_soup = BeautifulSoup(io.StringIO(textwrap.dedent("""/
            <table border="0" cellpadding="0" style="standardTable" width="100%">
            <tr bgcolor="#003399">
            <td align="center" class="medBlue-background" colspan="11" valign="middle"><strong>Title</strong></td>
            </tr>
            <tr>
            <td align="center" class="blue-background" width="20%"><b>Probability</b></td>
            <td align="center" class="blue-background" width="8%"><b>Nov<br/>29</b></td>
            <td align="center" class="blue-background" width="8%"><b>Nov<br/>30</b></td>
            <td align="center" class="blue-background" width="8%"><b>Dec<br/>01</b></td>
            <td align="center" class="blue-background" width="8%"><b>Dec<br/>02</b></td>
            <td align="center" class="blue-background" width="8%"><b>Dec<br/>03</b></td>
            </tr>
            <tr>
            <td align="center" bgcolor="#999999" class="normalText" height="33" width="20%">
                <font color="#0033FF"><b>10%</b></font></td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">12.2</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">24.4</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">36.7</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">49.0</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">62.5</td>
            </tr>
            <tr>
            <td align="center" bgcolor="#999999" class="normalText" height="33" width="20%">
                <font color="#00FFFF"><b>25%</b></font></td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">12.2</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">24.4</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">36.7</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">48.9</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">61.4</td>
            </tr>
            <tr>
            <td align="center" bgcolor="#999999" class="normalText" height="33" width="20%"><b>
                <font color="#33FF33">50%<br/>(Median)</font></b></td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">12.2</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">24.4</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">36.6</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">48.9</td>
            <td align="center" bgcolor="#CCCCCC" class="normalText" width="8%">61.2</td>
            </tr>
            </table>
        """)), 'html.parser')
        result = _utils._parse_blue_table(table_soup, 'test.html')
        self.assertIsInstance(result[0], pd.DataFrame)
        self.assertEqual(result[0]['Probability'].tolist(), ['10%', '25%', '50%(Median)'])
        self.assertIsInstance(result[1], list)

    def test__apply_conversions(self):
        """
        test UTC->PST/PDT and kcfs->cfs or kcfs->acre-feet conversions: flows (QINE, SQIN, SQME) are converted, levels
        (SSTG, STGE, PELE) stay in feet, and an unknown parameter code is rejected
        """
        def frame(parameters):
            columns = pd.MultiIndex.from_arrays([['LSEC1'] * len(parameters), parameters, [1] * len(parameters)],
                                                names=['location', 'parameter', 'member'])
            return pd.DataFrame(data=[[0.111] * len(parameters)] * 6, columns=columns,
                                index=pd.date_range('2023-11-01 12:00:00', periods=6, freq='h'))

        # kcfs -> acre-feet for flows; the stage column is unchanged; the GMT index is localized to UTC
        df, units, units_stage = _utils._apply_conversions(frame(['QINE', 'SSTG']), 'hourly', True, False)
        self.assertEqual(df.first_valid_index(), dt.datetime(2023, 11, 1, 12, tzinfo=dt.timezone.utc))
        self.assertEqual(str(df.index.tz), 'UTC')
        self.assertEqual(round(df[('LSEC1', 'QINE', 1)].iloc[0], 6), 9.173554)
        self.assertEqual(df[('LSEC1', 'SSTG', 1)].iloc[0], 0.111)
        self.assertEqual((units, units_stage), ('acre-feet', 'feet'))

        # kcfs -> cfs and conversion to Pacific; only flow columns, so no stage units
        df, units, units_stage = _utils._apply_conversions(frame(['QINE', 'SQIN', 'SQME']), 'hourly', False, True)
        expected_dt = utils.get_localized_datetime(dt.datetime(2023, 11, 1, 5), 'America/Los_Angeles')
        self.assertEqual(df.first_valid_index().to_pydatetime(), expected_dt)
        self.assertEqual(df.iloc[0].tolist(), [111.0, 111.0, 111.0])
        self.assertEqual((units, units_stage), ('cfs', None))

        # only level columns (e.g. an elevation ensemble), so no flow units
        df, units, units_stage = _utils._apply_conversions(frame(['PELE', 'STGE']), 'hourly', False, False)
        self.assertEqual(df.iloc[0].tolist(), [0.111, 0.111])
        self.assertEqual((units, units_stage), (None, 'feet'))

        with self.assertRaisesRegex(ValueError, r"unknown CNRFC parameter codes \['XXXX'\]"):
            _utils._apply_conversions(frame(['QINE', 'XXXX']), 'hourly', False, False)

    def test__read_forecast_csv(self):
        """
        test reading the two header rows (location, parameter) into (location, parameter, member) MultiIndex columns,
        numbering ensemble members from 1 per location and parameter (member 'deterministic' for deterministic files), and
        rejecting
        content that isn't a forecast CSV
        """
        deterministic = io.BytesIO(b'GMT,LSEC1,LSEC1,LSEC1L\n,QINE,SSTG,SQIN\n2026-12-01 12:00:00,0.1,59.08,0.2\n')
        df = _utils._read_forecast_csv(deterministic, 'test.csv', ensemble=False)
        self.assertEqual(df.columns.names, ['location', 'parameter', 'member'])
        self.assertEqual(df.columns.tolist(), [('LSEC1', 'QINE', 'deterministic'), ('LSEC1', 'SSTG', 'deterministic'),
                                               ('LSEC1L', 'SQIN', 'deterministic')])
        self.assertEqual(df.index.name, 'GMT')
        self.assertEqual(df.index[0], pd.Timestamp(2026, 12, 1, 12))
        self.assertEqual(df.iloc[0].tolist(), [0.1, 59.08, 0.2])

        ensemble = io.BytesIO(b'GMT,NBBC1,NBBC1,NBBC1,YWPC1,YWPC1\n,QINE,QINE,QINE,STGE,STGE\n'
                              b'2026-12-01 12:00:00,1,2,3,36.0,36.1\n')
        df = _utils._read_forecast_csv(ensemble, 'test.csv', ensemble=True)
        self.assertEqual(df.columns.names, ['location', 'parameter', 'member'])
        self.assertEqual(df.columns.tolist(), [('NBBC1', 'QINE', 1), ('NBBC1', 'QINE', 2), ('NBBC1', 'QINE', 3),
                                               ('YWPC1', 'STGE', 1), ('YWPC1', 'STGE', 2)])

        with self.assertRaisesRegex(ValueError, r'test.csv repeats a location and parameter'):
            _utils._read_forecast_csv(io.BytesIO(b'GMT,NBBC1,NBBC1\n,QINE,QINE\n2026-12-01 12:00:00,1,2\n'),
                                      'test.csv', ensemble=False)
        with self.assertRaisesRegex(ValueError, r'test.csv did not return a CNRFC forecast CSV'):
            _utils._read_forecast_csv(io.BytesIO(b'<!DOCTYPE html><html>404 Not Found</html>'), 'test.csv',
                                      ensemble=True)

    def test_get_watershed_forecast_location_filter(self):
        """
        test that cnrfc_id selects exactly that location's columns (NBBC1, not NBBC1L or NBBC1R), keeping stage in feet
        alongside flow, and that a location absent from the file raises
        """
        result = watersheds.get_deterministic_forecast_watershed('FeatherYuba', '2026120112', cnrfc_id='NBBC1')
        self.assertEqual(result['data'].columns.tolist(), [('NBBC1', 'QINE', 'deterministic')])
        self.assertEqual(result['info']['units'], 'cfs')
        self.assertNotIn('units_stage', result['info'])

        result = watersheds.get_deterministic_forecast_watershed('FeatherYuba', '2026120112', cnrfc_id='YWPC1')
        self.assertEqual(result['data'].columns.tolist(), [('YWPC1', 'STGE', 'deterministic')])
        self.assertTrue(result['data'][('YWPC1', 'STGE', 'deterministic')].between(20, 60).all())
        self.assertEqual(result['info']['units_stage'], 'feet')
        self.assertNotIn('units', result['info'])

        with self.assertRaisesRegex(ValueError, r'has no columns for location ZZZZ1'):
            watersheds.get_deterministic_forecast_watershed('FeatherYuba', '2026120112', cnrfc_id='ZZZZ1')

    def test_get_elevation_ensemble_forecast(self):
        """
        test the hourly reservoir elevation (PELE) ensemble for an elevation-only location (THLC1) and a location that
        also has flow ensembles (CLKC1), and the hint for an elevation-only location requested from
        get_ensemble_forecast
        """
        result = cnrfc.get_elevation_ensemble_forecast('THLC1')
        self.assertEqual(result['info']['url'], 'https://www.cnrfc.noaa.gov/csv/THLC1_hefs_csv_hourly_pele.csv')
        self.assertEqual(result['info']['type'], 'Hourly Elevation Ensemble Forecast')
        self.assertEqual(result['data'].shape[1], 44)
        self.assertEqual(result['data'].columns[0], ('THLC1', 'PELE', 1))
        self.assertTrue(result['data'].stack(level=[0, 1, 2], future_stack=True).between(6200, 6240).all())
        self.assertEqual(result['info']['units_stage'], 'feet')
        self.assertNotIn('units', result['info'])
        self.assertEqual(result['info']['watershed'], 'EastSierra')
        self.assertEqual(str(result['data'].index.tz), 'UTC')

        # CLKC1 has both: the flow ensemble from get_ensemble_forecast, elevation from get_elevation_ensemble_forecast
        result = cnrfc.get_elevation_ensemble_forecast('CLKC1', pdt_convert=True)
        self.assertEqual(set(result['data'].columns.get_level_values('parameter')), {'PELE'})
        self.assertEqual(str(result['data'].index.tz), 'America/Los_Angeles')
        self.assertNotIn('PELE', cnrfc.get_ensemble_forecast('CLKC1', 'hourly')['data'].columns.get_level_values(1))

        with self.assertRaisesRegex(ValueError, r'THLC1_hefs_csv_hourly.csv did not return .* use '
                                                r'get_elevation_ensemble_forecast'):
            cnrfc.get_ensemble_forecast('THLC1', 'hourly')

    def test_get_ensemble_forecast_watershed(self):
        """
        test for retrieiving an ensemble forecast watershed file for a forecast issuance prior to most recent
        """
        result = watersheds.get_ensemble_forecast_watershed('SalinasPajaro',
                                                       'hourly',
                                                       '2023010118',
                                                       acre_feet=False,
                                                       pdt_convert=False,
                                                       as_pdt=False,
                                                       cnrfc_id=None)
        self.assertEqual(result['data'].shape, (721, 924))
        self.assertEqual(result['data'].columns.names, ['location', 'parameter', 'member'])
        self.assertEqual(result['data'].tail(1)[('BTEC1', 'QINE', 1)].values[0], 226.94)
        self.assertEqual(result['data'].last_valid_index(), dt.datetime(2023, 1, 31, 18, tzinfo=dt.timezone.utc))
        self.assertEqual(result['info']['first_ordinate'], dt.datetime(2023, 1, 1, 18, tzinfo=dt.timezone.utc))
        self.assertEqual(result['info']['watershed'], 'SalinasPajaro')
        self.assertEqual(result['info']['url'],
                         'https://www.cnrfc.noaa.gov/csv/2023010118_SalinasPajaro_hefs_csv_hourly.zip')
        self.assertIsNone(result['info']['issue_time'])

    def test_get_esp_trace_analysis_url(self):
        """
        test that the build-your-own trace analysis product url is properly constructed for the provided options
        """
        url = cnrfc.get_esp_trace_analysis_url('FOLC1',
                                               interval='day',
                                               value_type='mean',
                                               plot_type='traces',
                                               table_type='forecastInfo',
                                               product_type='table',
                                               date_string='20231106',
                                               end_date_string='20231231')
        expected_url = '&'.join(['https://www.cnrfc.noaa.gov/ensembleProduct.php?id=FOLC1',
                                 'prodID=8',
                                 'interval=day',
                                 'valueType=mean',
                                 'plotType=traces',
                                 'tableType=forecastInfo',
                                 'productType=table',
                                 'dateSelection=custom',
                                 'date=20231106',
                                 'endDate=20231231'])
        self.maxDiff = 800
        self.assertEqual(url, expected_url)

        # custom analysis start and end dates map to startDate and endDate
        url = cnrfc.get_esp_trace_analysis_url('FOLC1',
                                               date_string='20231106',
                                               start_date_string='20231201',
                                               end_date_string='20231231')
        self.assertEqual(url, '&'.join(['https://www.cnrfc.noaa.gov/ensembleProduct.php?id=FOLC1',
                                        'prodID=8',
                                        'interval=day',
                                        'valueType=mean',
                                        'plotType=traces',
                                        'tableType=forecastInfo',
                                        'productType=table',
                                        'dateSelection=custom',
                                        'date=20231106',
                                        'startDate=20231201',
                                        'endDate=20231231']))

    def test__get_forecast_csv(self):
        """
        test for forecast CSV data retrieval to in-memory filelike object (private method)
        """
        result = _utils._get_forecast_csv('https://www.cnrfc.noaa.gov/csv/HLEC1_hefs_csv_hourly.csv')
        self.assertIsInstance(result, io.BytesIO)

        # check first line contains forecast point headers
        self.assertTrue(result.readline().decode('utf-8').startswith('GMT,HLEC1'))

        # check second line contains variables identifiers
        self.assertTrue(result.readline().decode('utf-8').startswith(',QINE,QINE'))

        # check third line starts with date/time of proper format and contains expected timeseries info
        pattern = r'^(\d{4}-\d{2}-\d{2} \d{2}:00:00),((\d+.\d+,)+)'
        self.assertTrue(len(re.match(pattern, result.readline().decode('utf-8')).groups()) > 2)

    @unittest.mock.patch('collect.cnrfc.cnrfc._get_forecast_csv')
    def test_get_forecast_csvdata_deprecated(self, mock_csv):
        """
        get_forecast_csvdata warns that it is deprecated, at the caller's line, and returns the same in-memory CSV as
        _get_forecast_csv (covered by test__get_forecast_csv)
        """
        url = 'https://www.cnrfc.noaa.gov/csv/HLEC1_hefs_csv_hourly.csv'
        with self.assertWarnsRegex(DeprecationWarning, 'get_forecast_csvdata is deprecated') as warning:
            result = cnrfc.get_forecast_csvdata(url)
        self.assertEqual(warning.filename, __file__)
        mock_csv.assert_called_once_with(url)
        self.assertIs(result, mock_csv.return_value)

    def test__get_cnrfc_content_restricted(self):
        """
        test that restricted content can be accessed through the provided credentials
        """
        result = _utils._get_cnrfc_content(
            'https://www.cnrfc.noaa.gov/restricted/graphicalRVF_tabular.php?id=FOLC1'
        )
        sample = BeautifulSoup(result, 'html.parser').find('pre').text.splitlines()[:9]
        self.assertEqual(sample[2], '# Location: American River - Folsom Lake (FOLC1)')
        self.assertTrue(sample[-1].startswith('# Maximum Observed Flow:'))

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test__get_cnrfc_auth_without_credentials(self):
        """
        test that credentials are not required for public URLs, but are required for restricted site URLs
        """
        self.assertIsNone(_utils._get_cnrfc_auth('https://www.cnrfc.noaa.gov/csv/HLEC1_hefs_csv_hourly.csv'))
        self.assertRaises(NotImplementedError,
                          _utils._get_cnrfc_auth,
                          'https://www.cnrfc.noaa.gov/restricted/graphicalRVF_csv.php?id=FOLC1')

    @unittest.mock.patch.dict(os.environ, {'CNRFC_USER': 'mock_user', 'CNRFC_PASSWORD': 'mock_password'}, clear=True)
    def test__get_cnrfc_auth_public_url(self):
        """
        test that credentials are not attached to public URLs even when available
        """
        self.assertIsNone(_utils._get_cnrfc_auth('https://www.cnrfc.noaa.gov/csv/HLEC1_hefs_csv_hourly.csv'))

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test__get_forecast_csv_without_credentials(self):
        """
        test that public forecast CSVs can be retrieved without CNRFC credentials
        """
        result = _utils._get_forecast_csv('https://www.cnrfc.noaa.gov/csv/HLEC1_hefs_csv_hourly.csv')
        self.assertTrue(result.readline().decode('utf-8').startswith('GMT,HLEC1'))

    def test_get_river_forecast_public(self):
        """
        test river forecast from the public graphicalRVF route
        """
        result = cnrfc.get_river_forecast('NMFC1')
        self.assertEqual(result['info']['url'], 'https://www.cnrfc.noaa.gov/graphicalRVF_csv.php?id=NMFC1')
        self.assertGreater(result['data']['forecast'].dropna().size, 0)

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_inflow_forecast_public(self):
        """
        test inflow forecast from the public "-inflows" route, without credentials
        """
        result = cnrfc.get_inflow_forecast('ORDC1')
        self.assertEqual(result['info']['url'], 'https://www.cnrfc.noaa.gov/graphicalRVF-inflows_csv.php?id=ORDC1')
        self.assertGreater(result['data']['forecast'].dropna().size, 0)
        self.assertEqual(result['info']['title'], 'FEATHER RIVER - LAKE OROVILLE (ORDC1)')

        # the index and every info time are localized to America/Los_Angeles
        self.assertEqual(str(result['data'].index.tz), 'America/Los_Angeles')
        self.assertEqual(result['data'].index.name, 'PDT/PST')
        for key in ['first_ordinate', 'issue_time', 'next_issue', 'downloaded']:
            with self.subTest(key=key):
                self.assertIsInstance(result['info'][key], dt.datetime)
                self.assertEqual(str(result['info'][key].tzinfo), 'America/Los_Angeles')
        self.assertLess(result['info']['issue_time'], result['info']['next_issue'])

    @unittest.mock.patch('collect.cnrfc.cnrfc._get_deterministic_forecast_meta', return_value=(None, None, '', ''))
    def test_get_inflow_forecast_daylight_saving(self, mock_meta):
        """
        test localizing deterministic CSV times on daylight saving nights: a repeated 1 AM is PDT then PST, a March
        file that skips 2 AM localizes, and a single 1 AM in November or a 2 AM row in March raises a ValueError
        """
        header = 'Date/Time (Pacific Time),Flow (CFS),Trend\n'
        cases = {
            'repeated 1 AM': ['11/01/2026 12 AM,10,', '11/01/2026 01 AM,11,+', '11/01/2026 01 AM,12,+',
                              '11/01/2026 02 AM,13,', '11/01/2026 03 AM,14,+'],
            'skipped 2 AM': ['03/14/2027 12 AM,10,', '03/14/2027 01 AM,11,+', '03/14/2027 03 AM,12,',
                             '03/14/2027 04 AM,13,+'],
            'single 1 AM': ['11/07/2027 12 AM,10,', '11/07/2027 01 AM,11,+', '11/07/2027 02 AM,12,',
                            '11/07/2027 03 AM,13,+'],
            '2 AM in March': ['03/14/2027 01 AM,10,', '03/14/2027 02 AM,11,+', '03/14/2027 03 AM,12,',
                              '03/14/2027 04 AM,13,+'],
        }
        results = {}
        for name, rows in cases.items():
            csv = io.BytesIO((header + '\n'.join(rows) + '\n').encode())
            with unittest.mock.patch('collect.cnrfc.cnrfc._get_forecast_csv', return_value=csv):
                if name in ['single 1 AM', '2 AM in March']:
                    with self.subTest(name=name):
                        with self.assertRaisesRegex(ValueError, r'unable to localize the times .* daylight saving'):
                            cnrfc.get_inflow_forecast('ZZZZ1')
                else:
                    results[name] = cnrfc.get_inflow_forecast('ZZZZ1')['data'].index

        self.assertEqual([x.isoformat() for x in results['repeated 1 AM']],
                         ['2026-11-01T00:00:00-07:00', '2026-11-01T01:00:00-07:00', '2026-11-01T01:00:00-08:00',
                          '2026-11-01T02:00:00-08:00', '2026-11-01T03:00:00-08:00'])
        self.assertEqual([x.isoformat() for x in results['skipped 2 AM']],
                         ['2027-03-14T00:00:00-08:00', '2027-03-14T01:00:00-08:00', '2027-03-14T03:00:00-07:00',
                          '2027-03-14T04:00:00-07:00'])

    def test_constants(self):
        """
        test that URL_BASE is the public CNRFC site and each DETERMINISTIC_PRODUCTS entry has the routes and CSV layout
        fields that the get_*_forecast and get_*_forecast_meta methods read
        """
        self.assertEqual(constants.URL_BASE, 'https://www.cnrfc.noaa.gov')
        self.assertEqual(sorted(constants.DETERMINISTIC_PRODUCTS), ['inflow', 'release', 'rvf'])
        required = {'type', 'csv', 'page', 'date_column', 'timezone', 'value_columns', 'other_columns',
                    'forecast_column'}
        for product, spec in constants.DETERMINISTIC_PRODUCTS.items():
            with self.subTest(product=product):
                self.assertEqual(required - set(spec), set())
                self.assertEqual(spec['timezone'], 'America/Los_Angeles')
                self.assertFalse(spec['csv'].startswith(('/', 'http')))
                self.assertFalse(spec['page'].startswith(('/', 'http')))
                for column, value_spec in spec['value_columns'].items():
                    self.assertEqual(set(value_spec), {'units', 'suffix'})
                self.assertIn('', [value_spec['suffix'] for value_spec in spec['value_columns'].values()])

    def test__parse_pacific_time(self):
        """
        test that CNRFC Pacific times are localized to America/Los_Angeles, including the repeated hour when clocks
        fall back, and that a PST/PDT label that disagrees with America/Los_Angeles, or a clock time skipped when
        clocks spring forward, is rejected
        """
        cases = [
            ('Nov 30, 2026 at 2:30 PM PST', '2026-11-30T14:30:00-08:00'),
            ('Jul 1, 2026 at 2:30 PM PDT', '2026-07-01T14:30:00-07:00'),

            # spring forward, Mar 8, 2026: 2:00 AM PST becomes 3:00 AM PDT
            ('Mar 8, 2026 at 1:59 AM PST', '2026-03-08T01:59:00-08:00'),
            ('Mar 8, 2026 at 3:00 AM PDT', '2026-03-08T03:00:00-07:00'),

            # fall back, Nov 1, 2026: 2:00 AM PDT becomes 1:00 AM PST, so 1:00-1:59 AM occurs twice
            ('Nov 1, 2026 at 12:59 AM PDT', '2026-11-01T00:59:00-07:00'),
            ('Nov 1, 2026 at 1:00 AM PDT', '2026-11-01T01:00:00-07:00'),
            ('Nov 1, 2026 at 1:30 AM PDT', '2026-11-01T01:30:00-07:00'),
            ('Nov 1, 2026 at 1:59 AM PDT', '2026-11-01T01:59:00-07:00'),
            ('Nov 1, 2026 at 1:00 AM PST', '2026-11-01T01:00:00-08:00'),
            ('Nov 1, 2026 at 1:30 AM PST', '2026-11-01T01:30:00-08:00'),
            ('Nov 1, 2026 at 1:59 AM PST', '2026-11-01T01:59:00-08:00'),
            ('Nov 1, 2026 at 2:00 AM PST', '2026-11-01T02:00:00-08:00'),
        ]
        for text, expected in cases:
            with self.subTest(text=text):
                result = _utils._parse_pacific_time(text)
                self.assertEqual(result.isoformat(), expected)
                self.assertEqual(str(result.tzinfo), 'America/Los_Angeles')

        rejected = [
            'Jul 1, 2026 at 2:30 PM PST',
            'Nov 30, 2026 at 2:30 PM PDT',

            # labels on the wrong side of a transition
            'Mar 8, 2026 at 3:00 AM PST',
            'Nov 1, 2026 at 12:59 AM PST',
            'Nov 1, 2026 at 2:00 AM PDT',
        ]
        for text in rejected:
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, r'does not match America/Los_Angeles'):
                    _utils._parse_pacific_time(text)

        # spring forward, Mar 8, 2026: 2:00-2:59 AM never happens, with either label
        for text in ['Mar 8, 2026 at 2:00 AM PST', 'Mar 8, 2026 at 2:00 AM PDT',
                     'Mar 8, 2026 at 2:30 AM PST', 'Mar 8, 2026 at 2:30 AM PDT',
                     'Mar 8, 2026 at 2:59 AM PST', 'Mar 8, 2026 at 2:59 AM PDT']:
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, r'does not exist in America/Los_Angeles'):
                    _utils._parse_pacific_time(text)

        # the PST/PDT label is required
        for text in ['Nov 30, 2026 at 2:30 PM', 'Nov 30, 2026 at 2:30 PM UTC', 'Nov 30, 2026 at 22:30 GMT']:
            with self.subTest(text=text):
                with self.assertRaisesRegex(ValueError, r'does not end in PST or PDT'):
                    _utils._parse_pacific_time(text)

    def test__raise_if_invalid_id(self):
        """
        test that CNRFC's invalid ID response is reported as a ValueError naming the location and URL
        """
        url = 'https://www.cnrfc.noaa.gov/graphicalRelease_csv.php?id=NMFC1'
        with self.assertRaisesRegex(ValueError, r'CNRFC does not serve this forecast product for NMFC1'):
            _utils._raise_if_invalid_id('NMFC1', url, b'ERROR: Invalid ID Entered (Value Given: NMFC1)')
        _utils._raise_if_invalid_id('ORDC1', url, b'Date/Time,Release Flow (CFS),Trend\n')

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_forecast_unavailable(self):
        """
        test the messages for the ways CNRFC answers a request for a product it doesn't serve at a location
        """
        cases = [
            # "Invalid ID" with HTTP 200: no inflow forecast at a release-only location
            ('HAWC1', cnrfc.get_inflow_forecast, r'does not serve this forecast product for HAWC1'),
            # "Invalid ID" with HTTP 200: no release forecast at a river-only location
            ('NMFC1', cnrfc.get_release_forecast, r'does not serve this forecast product for NMFC1'),
            # "Invalid ID" with HTTP 400: unknown code on the river forecast route
            ('ZZZZ1', cnrfc.get_river_forecast, r'does not serve this forecast product for ZZZZ1'),
            # column headers without rows: no river forecast at an inflow-only location
            ('FOLC1', cnrfc.get_river_forecast, r'no forecast data for FOLC1'),
        ]
        for cnrfc_id, method, message in cases:
            with self.subTest(cnrfc_id=cnrfc_id, method=method.__name__):
                with self.assertRaisesRegex(ValueError, message):
                    method(cnrfc_id)

        # product pages answer "Invalid ID" too
        with self.assertRaisesRegex(ValueError, r'does not serve this forecast product for FOLC1'):
            cnrfc.get_river_forecast_meta('FOLC1')

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_forecast_river_and_inflow(self):
        """
        test that a location with both river and reservoir inflow forecasts returns distinct river and
        inflow forecasts
        """
        river = cnrfc.get_river_forecast('BDBC1')
        self.assertEqual(river['info']['url'], 'https://www.cnrfc.noaa.gov/graphicalRVF_csv.php?id=BDBC1')

        # river forecast returns flow and stage series, split into forecast and historical, when the CSV has both
        for column in ['Flow (CFS)', 'Stage (Feet)', 'forecast', 'historical', 'forecast_stage', 'historical_stage']:
            with self.subTest(column=column):
                self.assertIn(column, river['data'].columns)
                self.assertGreater(river['data'][column].dropna().size, 0)
        self.assertEqual(river['info']['units'], 'cfs')
        self.assertEqual(river['info']['units_stage'], 'feet')

        inflow = cnrfc.get_inflow_forecast('BDBC1')
        self.assertEqual(inflow['info']['url'], 'https://www.cnrfc.noaa.gov/graphicalRVF-inflows_csv.php?id=BDBC1')
        self.assertEqual(inflow['info']['type'], 'Deterministic Inflow Forecast')
        self.assertNotIn('forecast_stage', inflow['data'].columns)
        self.assertNotIn('units_stage', inflow['info'])
        self.assertGreater(inflow['data']['forecast'].dropna().size, 0)

        # flow and stage forecasts start at the same timestep
        self.assertEqual(river['data']['forecast'].first_valid_index(),
                         river['data']['forecast_stage'].first_valid_index())

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_river_forecast_stage_only(self):
        """
        test a stage-only river forecast location (CLKC1, Clear Lake), whose CSV has no flow column and a blank Trend
        column; the forecast start comes from the Observed/Forecast column
        """
        result = cnrfc.get_river_forecast('CLKC1')
        for column in ['forecast_stage', 'historical_stage']:
            with self.subTest(column=column):
                self.assertGreater(result['data'][column].dropna().size, 0)
        for absent in ['forecast', 'historical']:
            with self.subTest(absent=absent):
                self.assertNotIn(absent, result['data'].columns)
        self.assertEqual(result['info']['units_stage'], 'feet')
        self.assertNotIn('units', result['info'])

        # forecast starts at the first 'Forecast' row, not the last row
        first = result['data']['forecast_stage'].first_valid_index()
        self.assertEqual(result['info']['first_ordinate'], first.to_pydatetime())
        self.assertLess(first, result['data'].index.max())
        self.assertEqual(result['data'].loc[first, 'Observed/Forecast'], 'Forecast')

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_release_forecast(self):
        """
        test reservoir release forecasts from graphicalRelease_csv.php ('Date/Time' and 'Release Flow (CFS)' columns)
        with metadata from reservoirRelease.php
        """
        for cnrfc_id in ['COYC1', 'NBBC1', 'ORDC1', 'PFTC1', 'EXQC1']:
            with self.subTest(cnrfc_id=cnrfc_id):
                result = cnrfc.get_release_forecast(cnrfc_id)
                self.assertEqual(result['info']['url'],
                                 f'https://www.cnrfc.noaa.gov/graphicalRelease_csv.php?id={cnrfc_id}')
                self.assertEqual(result['info']['type'], 'Deterministic Release Forecast')
                self.assertTrue(result['info']['title'].endswith(f'({cnrfc_id})'))
                self.assertIn('Release Flow (CFS)', result['data'].columns)
                self.assertGreater(result['data']['forecast'].dropna().size, 0)
                self.assertGreater(result['data']['historical'].dropna().size, 0)

    @unittest.mock.patch.dict(os.environ, {}, clear=True)
    def test_get_release_forecast_times_are_pacific(self):
        """
        test that release forecast times are Pacific, as DETERMINISTIC_PRODUCTS['release']['timezone'] assumes: the
        release CSV's 'Date/Time' header names no zone, so its timesteps must match those of the same reservoir's inflow
        CSV, whose header is 'Date/Time (Pacific Time)'; a release CSV in UTC/GMT would be offset by 7 or 8 hours
        """
        self.assertEqual(constants.DETERMINISTIC_PRODUCTS['release']['timezone'], 'America/Los_Angeles')
        self.assertEqual(constants.DETERMINISTIC_PRODUCTS['inflow']['date_column'], 'Date/Time (Pacific Time)')

        for cnrfc_id in ['NBBC1', 'ORDC1']:
            with self.subTest(cnrfc_id=cnrfc_id):
                release = cnrfc.get_release_forecast(cnrfc_id)
                inflow = cnrfc.get_inflow_forecast(cnrfc_id)
                self.assertEqual(release['info']['first_ordinate'], inflow['info']['first_ordinate'])
                self.assertTrue(release['data'].index.equals(inflow['data'].index))

    @unittest.mock.patch('collect.cnrfc.cnrfc._get_forecast_csv',
                         return_value=io.BytesIO(b'Timestamp,Release (CFS)\n11/24/2026 02 PM,100\n'))
    def test_get_release_forecast_unexpected_layout(self, mock_csv):
        """
        test that a CSV without the expected date, value, and trend columns raises a ValueError naming the columns
        """
        with self.assertRaisesRegex(ValueError, r"expected \['Date/Time', 'Trend', 'Release Flow \(CFS\)'\]"):
            cnrfc.get_release_forecast('ORDC1')
        mock_csv.assert_called_once()

    def test_get_deterministic_forecast_deprecated(self):
        """
        test that the deprecated methods warn and dispatch to the matching per-forecast method: by product, or by the
        0.0.4 release flag (keyword or positional), where release=False is the inflow forecast for a reservoir inflow
        point (ORDC1) and the river forecast otherwise (NMFC1, and BDBC1, which has both); unknown products and
        release=True with another product raise before any request is made
        """
        shims = {
            cnrfc.get_deterministic_forecast: ('truncate_historical', 'get_{}_forecast'),
            cnrfc.get_forecast_meta_deterministic: ('first_ordinate', 'get_{}_forecast_meta'),
        }
        names = {'rvf': 'river', 'inflow': 'inflow', 'release': 'release'}
        cases = [
            ('ORDC1', {'product': 'rvf'}, 'rvf'),
            ('ORDC1', {'product': 'inflow'}, 'inflow'),
            ('ORDC1', {'product': 'release'}, 'release'),
            ('ORDC1', {'release': True, 'product': 'release'}, 'release'),
            ('ORDC1', {'release': True}, 'release'),
            ('ORDC1', {}, 'inflow'),
            ('ORDC1', {'release': False}, 'inflow'),
            ('NMFC1', {}, 'rvf'),
            ('BDBC1', {}, 'rvf'),
        ]
        for shim, (flag, template) in shims.items():
            for cnrfc_id, kwargs, product in cases:
                target = template.format(names[product])
                with self.subTest(method=shim.__name__, cnrfc_id=cnrfc_id, kwargs=kwargs):
                    with unittest.mock.patch(f'collect.cnrfc.cnrfc.{target}', return_value='result') as mock_target:
                        with self.assertWarns(DeprecationWarning):
                            self.assertEqual(shim(cnrfc_id, **kwargs), 'result')
                    mock_target.assert_called_once_with(cnrfc_id, **{flag: False})

            # 0.0.4 positional form: (cnrfc_id, flag, release)
            with self.subTest(method=shim.__name__, positional=True):
                with unittest.mock.patch(f'collect.cnrfc.cnrfc.{template.format("release")}',
                                         return_value='result') as mock_target:
                    with self.assertWarns(DeprecationWarning):
                        self.assertEqual(shim('ORDC1', True, True), 'result')
                mock_target.assert_called_once_with('ORDC1', **{flag: True})

            for product in ['river', 'reservoir']:
                with self.subTest(method=shim.__name__, product=product):
                    with self.assertWarns(DeprecationWarning):
                        with self.assertRaisesRegex(ValueError, r"choose one of \['rvf', 'inflow', 'release'\]"):
                            shim('ORDC1', product=product)

            with self.subTest(method=shim.__name__, conflict=True):
                with self.assertWarns(DeprecationWarning):
                    with self.assertRaisesRegex(ValueError, r"release=True conflicts with product='inflow'"):
                        shim('ORDC1', release=True, product='inflow')

    def test_download_watershed_file(self):
        """
        test for downloading watershed file to local file system (in this case, downloaded to in-memory object)
        """
        result, filename = watersheds.download_watershed_file(
            'cacheputah',
            '2026113012',
            'ensemble',
            duration='daily',
            return_content=True
        )

        self.assertIsInstance(result, io.BytesIO)
        self.assertIsInstance(filename, str)

        # check the correct filename is returned
        self.assertEqual(filename, '2026113012_cacheputah_hefs_csv_daily.csv')

        # check first line contains forecast point headers
        self.assertTrue(result.readline().decode('utf-8').startswith('GMT,CLKC1'))

        # check second line contains variables identifiers
        self.assertTrue(result.readline().decode('utf-8').startswith(',SQME,SQME'))

        # check third line contains expected timeseries info
        self.assertTrue(result.readline().decode('utf-8').startswith('2026-11-30 12:00:00,0.74872524,'))

    @unittest.mock.patch('collect.cnrfc.watersheds._get_forecast_csv', return_value=io.BytesIO(b'GMT\n'))
    @unittest.mock.patch('collect.utils.utils.get_web_status', return_value=True)
    def test_download_watershed_file_duration(self, mock_status, mock_csv):
        """
        test that duration is optional for deterministic files (hourly only) and 'daily' raises, and that ensemble
        files require a duration; the errors are raised before any request
        """
        url = 'https://www.cnrfc.noaa.gov/csv/2026113012_cacheputah_csv_export.zip'
        for duration in [None, 'hourly', 'H']:
            with self.subTest(duration=duration):
                _, filename = watersheds.download_watershed_file('cacheputah', '2026113012', 'deterministic',
                                                                 duration=duration, return_content=True)
                self.assertEqual(filename, '2026113012_cacheputah_csv_export.csv')
                mock_status.assert_called_with(url)

        mock_status.reset_mock()
        with self.assertRaisesRegex(ValueError, r"deterministic forecasts with duration 'daily' do not exist"):
            watersheds.download_watershed_file('cacheputah', '2026113012', 'deterministic', duration='daily')
        with self.assertRaisesRegex(ValueError, r"duration \('hourly' or 'daily'\) is required for ensemble"):
            watersheds.download_watershed_file('cacheputah', '2026113012', 'ensemble')
        mock_status.assert_not_called()

    @unittest.mock.patch('collect.cnrfc.watersheds._get_forecast_csv')
    @unittest.mock.patch('collect.utils.utils.get_web_status', return_value=False)
    def test_download_watershed_file_missing(self, mock_status, mock_csv):
        """
        test that a watershed file the server does not return (e.g. not yet issued, or a misspelled watershed) raises
        BadZipFile naming the URL, without stepping back to an earlier cycle or requesting the file
        """
        url = 'https://www.cnrfc.noaa.gov/csv/2026113012_cacheputah_hefs_csv_daily.zip'
        with self.assertRaisesRegex(zipfile.BadZipFile, re.escape(url)):
            watersheds.download_watershed_file('cacheputah', '2026113012', 'ensemble', duration='daily',
                                               return_content=True)
        mock_status.assert_called_once_with(url)
        mock_csv.assert_not_called()

    @unittest.mock.patch('collect.cnrfc.watersheds._get_forecast_csv',
                         side_effect=zipfile.BadZipFile('File is not a zip file'))
    @unittest.mock.patch('collect.utils.utils.get_web_status', return_value=True)
    def test_download_watershed_file_not_zip(self, mock_status, mock_csv):
        """
        test that a watershed URL that responds with something other than a zip file raises BadZipFile naming the URL,
        with zipfile's own error kept as the cause
        """
        url = 'https://www.cnrfc.noaa.gov/csv/2026113012_cacheputah_hefs_csv_daily.zip'
        with self.assertRaisesRegex(zipfile.BadZipFile, re.escape(url)) as cm:
            watersheds.download_watershed_file('cacheputah', '2026113012', 'ensemble', duration='daily',
                                               return_content=True)
        mock_csv.assert_called_once_with(url)
        self.assertIsInstance(cm.exception.__cause__, zipfile.BadZipFile)
        self.assertEqual(str(cm.exception.__cause__), 'File is not a zip file')


if __name__ == '__main__':
    unittest.main()

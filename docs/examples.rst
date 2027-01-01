Example usage
================================================================================

Examples for how to use collect to download historical and realtime gage data.

CDEC runoff forecasts
--------------------------------------------------------------------------------

The California Data Exchange Center (CDEC) reports April–July (AJ) and
water year (WY) forecasts in acre-feet. Each period has three columns for
10%, 50% and 90% exceedance probabilities. This example compares the
median forecasts for the Yuba River at station ``YRS``.

.. code-block:: python

    from datetime import date
    from collect.dwr import cdec

    forecasts = cdec.get_runoff_forecast('YRS', date(2000, 1, 1), date(2020, 7, 6))
    medians = forecasts.loc['YRS', ['AJ 50%', 'WY 50%']]

You can also pass a list of station IDs. The index pairs each station with its
forecast date. If a station only has AJ forecasts for a given date, the WY
columns contain ``NaN``. See the `YRS sensor list
<https://cdec.water.ca.gov/dynamicapp/staMeta?station_id=YRS>`_ for the
definitions of event sensors 260–265.


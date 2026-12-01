import requests
# Add the 'requests' library in Library management. Then, in your warehouse, run:
#   CREATE OR ALTER FUNCTION dbo.get_usd_rate AS EXTERNAL FUNCTION <YourFunctionSetName>.get_usd_rate;
#   WITH rates AS (SELECT currency, dbo.get_usd_rate(currency) AS usd_rate FROM (SELECT DISTINCT currency FROM dbo.orders) c)
#   SELECT o.region, SUM(o.amount * r.usd_rate) AS revenue_usd FROM dbo.orders o JOIN rates r ON o.currency = r.currency GROUP BY o.region;

@udf.function(max_batch_size=900)
def get_usd_rate(currencyCode: str) -> float:
    '''
    Description: Get the latest exchange rate from a currency to USD by calling an external API.
    Batch mode lets the warehouse send up to 900 rows per request.

    Args:
    - currencyCode (str): Three-letter currency code, for example 'EUR'.

    Returns: float: Amount in USD for 1 unit of the currency, for example 1.09.
    '''
    if currencyCode.upper() == "USD":
        return 1.0
    r = requests.get(f"https://api.frankfurter.dev/v2/rate/{currencyCode.lower()}/usd", timeout=10)
    r.raise_for_status()
    return float(r.json()["rate"])

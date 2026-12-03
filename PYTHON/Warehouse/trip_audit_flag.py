# Use with the sample warehouse (dbo.Trip and dbo.Medallion). In your warehouse, run:
#   CREATE OR ALTER FUNCTION dbo.trip_audit_flag RETURNS VARCHAR(200) AS EXTERNAL FUNCTION <YourFunctionSetName>.trip_audit_flag;
#   SELECT M.MedallionCode, COUNT(*) AS flagged_trips, SUM(T.TotalAmount) AS flagged_revenue
#   FROM dbo.Trip AS T JOIN dbo.Medallion AS M ON T.MedallionID = M.MedallionID
#   WHERE dbo.trip_audit_flag(T.TripDistanceMiles, T.TripDurationSeconds, T.FareAmount, T.TipAmount, T.TotalAmount) <> 'OK'
#   GROUP BY M.MedallionCode ORDER BY flagged_trips DESC;

@udf.function(max_batch_size=900)
def trip_audit_flag(distanceMiles: float, durationSeconds: int, fareAmount: float, tipAmount: float, totalAmount: float) -> str:
    '''
    Description: Flag suspicious taxi trips, such as impossible speeds, zero-distance trips with large fares, and unusually high tips.
    Batch mode lets the warehouse send up to 900 rows per request.

    Args:
    - distanceMiles (float): Trip distance in miles.
    - durationSeconds (int): Trip duration in seconds.
    - fareAmount (float): Fare amount.
    - tipAmount (float): Tip amount.
    - totalAmount (float): Total amount charged.

    Returns: str: 'OK', or a comma-separated list of flags, for example 'ImpossibleSpeed,TipExceedsFare'.
    '''
    distanceMiles, fareAmount, tipAmount, totalAmount = distanceMiles or 0, fareAmount or 0, tipAmount or 0, totalAmount or 0
    flags = []
    hours = (durationSeconds or 0) / 3600
    if hours > 0 and distanceMiles / hours > 80:
        flags.append("ImpossibleSpeed")
    if distanceMiles < 0.1 and fareAmount > 20:
        flags.append("ZeroDistanceHighFare")
    if fareAmount > 0 and tipAmount / fareAmount > 1.0:
        flags.append("TipExceedsFare")
    if fareAmount > 0 and totalAmount < fareAmount:
        flags.append("TotalBelowFare")
    if distanceMiles > 0 and fareAmount / distanceMiles > 25:
        flags.append("HighFarePerMile")
    return "OK" if not flags else ",".join(flags)

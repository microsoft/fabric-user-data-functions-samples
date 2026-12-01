import h3
# Add the 'h3' library in Library management. Then, in your warehouse, run:
#   CREATE OR ALTER FUNCTION dbo.get_h3_cell AS EXTERNAL FUNCTION <YourFunctionSetName>.get_h3_cell;
#   SELECT dbo.get_h3_cell(Latitude, Longitude, 9) AS H3Cell FROM dbo.Delivery;

@udf.function(max_batch_size=900)
def get_h3_cell(latitude: float, longitude: float, resolution: int) -> str:
    '''
    Description: Get the H3 hexagon grid cell for a latitude/longitude point, for example to group rows for a heat map.
    Batch mode lets the warehouse send up to 900 rows per request.

    Args:
    - latitude (float): Latitude in decimal degrees.
    - longitude (float): Longitude in decimal degrees.
    - resolution (int): H3 resolution from 0 (largest cells) to 15 (smallest cells).

    Returns: str: H3 cell ID, for example '89283082e73ffff', or '' if the coordinates are missing or out of range.
    '''
    if not 0 <= resolution <= 15:
        raise fn.UserThrownError("Resolution must be between 0 and 15.", {"resolution": resolution})
    if latitude is None or longitude is None or not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return ""
    return h3.latlng_to_cell(latitude, longitude, resolution)

from shapely import wkt
from shapely.geometry import Point
# Add the 'shapely' library in Library management. Then, in your warehouse, run:
#   CREATE OR ALTER FUNCTION dbo.is_point_in_zone AS EXTERNAL FUNCTION <YourFunctionSetName>.is_point_in_zone;
#   SELECT s.StoreId, t.TerritoryName FROM dbo.Store AS s CROSS JOIN dbo.SalesTerritory AS t
#   WHERE dbo.is_point_in_zone(s.Latitude, s.Longitude, t.BoundaryWkt) = 1;

# Each row sends the whole zone boundary, so a smaller batch keeps requests under the 4 MB limit.
@udf.function(max_batch_size=100)
def is_point_in_zone(latitude: float, longitude: float, zoneWkt: str) -> bool:
    '''
    Description: Check whether a latitude/longitude point is inside a zone stored as WKT text, since warehouse tables can't store geography types.

    Args:
    - latitude (float): Latitude in decimal degrees.
    - longitude (float): Longitude in decimal degrees.
    - zoneWkt (str): Zone boundary as a WKT POLYGON or MULTIPOLYGON in longitude/latitude order.

    Returns: bool: True if the point is inside or on the edge of the zone, otherwise False.
    '''
    if latitude is None or longitude is None or not zoneWkt:
        return False
    try:
        zone = wkt.loads(zoneWkt)
    except Exception:
        raise fn.UserThrownError("zoneWkt isn't valid WKT.", {"zoneWkt": zoneWkt[:200]})
    return zone.covers(Point(longitude, latitude))

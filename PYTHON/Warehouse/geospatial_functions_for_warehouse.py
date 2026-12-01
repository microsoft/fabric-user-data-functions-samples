import h3
from shapely import wkt
from shapely.geometry import Point

# Call these functions from T-SQL in a Fabric warehouse to run geospatial logic on latitude/longitude columns.
# Warehouse tables can't store geography or geometry types, so locations are usually stored as
# latitude/longitude columns and shapes as well-known text (WKT) in varchar columns.
# 1. Select 'Library management' and add the 'h3' and 'shapely' libraries, then publish.
# 2. In your warehouse, create T-SQL proxy functions. Replace <YourFunctionSetName> with the name of this item:
#
#    CREATE OR ALTER FUNCTION dbo.get_h3_cell
#    AS EXTERNAL FUNCTION <YourFunctionSetName>.get_h3_cell;
#
#    CREATE OR ALTER FUNCTION dbo.is_point_in_zone
#    AS EXTERNAL FUNCTION <YourFunctionSetName>.is_point_in_zone;
#
# 3. Use the proxy functions in queries. With max_batch_size set, the warehouse sends many rows per request:
#
#    -- Count deliveries per H3 cell (about 0.1 km2 per cell at resolution 9) for a heat map
#    SELECT H3Cell, COUNT(*) AS Deliveries
#    FROM (SELECT dbo.get_h3_cell(Latitude, Longitude, 9) AS H3Cell FROM dbo.Delivery) AS d
#    GROUP BY H3Cell;
#
#    -- Assign each store to the sales territory that contains it
#    SELECT s.StoreId, t.TerritoryName
#    FROM dbo.Store AS s
#    CROSS JOIN dbo.SalesTerritory AS t
#    WHERE dbo.is_point_in_zone(s.Latitude, s.Longitude, t.BoundaryWkt) = 1;
#
# If you change max_batch_size, publish first and then rerun CREATE OR ALTER FUNCTION.

@udf.function(max_batch_size=900)
def get_h3_cell(latitude: float, longitude: float, resolution: int) -> str:
    '''
    Description: Return the H3 hexagonal grid cell that contains a latitude/longitude point.

    Args:
    - latitude (float): Latitude in decimal degrees, between -90 and 90.
    - longitude (float): Longitude in decimal degrees, between -180 and 180.
    - resolution (int): H3 resolution from 0 (largest cells) to 15 (smallest cells).

    Returns: str: H3 cell ID, for example '89283082e73ffff', or '' if the coordinates are missing or out of range.
    '''
    if not 0 <= resolution <= 15:
        raise fn.UserThrownError("Resolution must be between 0 and 15.", {"resolution": resolution})

    if latitude is None or longitude is None or not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return ""

    return h3.latlng_to_cell(latitude, longitude, resolution)

# Each row sends the full zone WKT, so a smaller batch keeps large polygons within the 4 MB request limit.
@udf.function(max_batch_size=100)
def is_point_in_zone(latitude: float, longitude: float, zoneWkt: str) -> bool:
    '''
    Description: Check whether a latitude/longitude point falls inside a zone described as WKT (well-known text).

    Args:
    - latitude (float): Latitude in decimal degrees.
    - longitude (float): Longitude in decimal degrees.
    - zoneWkt (str): Zone boundary as a WKT POLYGON or MULTIPOLYGON in longitude/latitude order,
      for example 'POLYGON((-122.4 47.5, -122.2 47.5, -122.2 47.7, -122.4 47.7, -122.4 47.5))'.

    Returns: bool: True if the point is inside or on the boundary of the zone, otherwise False.
    '''
    if latitude is None or longitude is None or not zoneWkt:
        return False

    try:
        zone = wkt.loads(zoneWkt)
    except Exception:
        raise fn.UserThrownError("zoneWkt isn't valid WKT.", {"zoneWkt": zoneWkt[:200]})

    # WKT uses x/y order, which is longitude/latitude.
    return zone.covers(Point(longitude, latitude))

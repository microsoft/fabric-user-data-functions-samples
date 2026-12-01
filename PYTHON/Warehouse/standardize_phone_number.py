import phonenumbers
# Add the 'phonenumbers' library in Library management. Then, in your warehouse, run:
#   CREATE OR ALTER FUNCTION dbo.standardize_phone_number AS EXTERNAL FUNCTION <YourFunctionSetName>.standardize_phone_number;
#   SELECT NULLIF(dbo.standardize_phone_number(Phone, CountryCode), '') AS Phone FROM dbo.Customer;

@udf.function(max_batch_size=900)
def standardize_phone_number(phoneNumber: str, defaultRegion: str) -> str:
    '''
    Description: Convert a phone number to E.164 format. Batch mode lets the warehouse send up to 900 rows per request.

    Args:
    - phoneNumber (str): Phone number as entered, for example '(425) 555-0100'.
    - defaultRegion (str): Two-letter country code used when the number has no country prefix, for example 'US'.

    Returns: str: Phone number in E.164 format, for example '+14255550100', or '' if it's missing or invalid.
    '''
    if not phoneNumber or not phoneNumber.strip():
        return ""
    try:
        parsed = phonenumbers.parse(phoneNumber, defaultRegion.strip().upper() if defaultRegion else None)
    except phonenumbers.NumberParseException:
        return ""
    if not phonenumbers.is_valid_number(parsed):
        return ""
    return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)

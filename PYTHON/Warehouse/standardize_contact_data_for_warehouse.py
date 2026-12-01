import phonenumbers
from email_validator import validate_email, EmailNotValidError

# Call these functions from T-SQL in a Fabric warehouse to clean up customer contact data.
# 1. Select 'Library management' and add the 'phonenumbers' and 'email-validator' libraries, then publish.
# 2. In your warehouse, create T-SQL proxy functions. Replace <YourFunctionSetName> with the name of this item:
#
#    CREATE OR ALTER FUNCTION dbo.standardize_phone_number
#    AS EXTERNAL FUNCTION <YourFunctionSetName>.standardize_phone_number;
#
#    CREATE OR ALTER FUNCTION dbo.standardize_email
#    AS EXTERNAL FUNCTION <YourFunctionSetName>.standardize_email;
#
# 3. Use the proxy functions in queries. With max_batch_size set, the warehouse sends up to 900 rows per request:
#
#    SELECT CustomerId,
#           NULLIF(dbo.standardize_phone_number(Phone, CountryCode), '') AS PhoneE164,
#           NULLIF(dbo.standardize_email(Email), '') AS EmailNormalized
#    FROM dbo.Customer;
#
# If you change max_batch_size, publish first and then rerun CREATE OR ALTER FUNCTION.

@udf.function(max_batch_size=900)
def standardize_phone_number(phoneNumber: str, defaultRegion: str) -> str:
    '''
    Description: Convert a phone number to E.164 format, or return an empty string if it is missing or invalid.

    Args:
    - phoneNumber (str): Phone number as entered, for example '(425) 555-0100' or '+44 20 7946 0958'.
    - defaultRegion (str): Two-letter ISO country code used when the number has no country prefix, for example 'US'.

    Returns: str: Phone number in E.164 format, for example '+14255550100', or '' if the value is not a valid phone number.
    '''
    if not phoneNumber or not phoneNumber.strip():
        return ""

    region = defaultRegion.strip().upper() if defaultRegion else None
    try:
        parsed = phonenumbers.parse(phoneNumber, region)
    except phonenumbers.NumberParseException:
        return ""

    if not phonenumbers.is_valid_number(parsed):
        return ""

    return phonenumbers.format_number(parsed, phonenumbers.PhoneNumberFormat.E164)

@udf.function(max_batch_size=900)
def standardize_email(emailAddress: str) -> str:
    '''
    Description: Validate the syntax of an email address and return its normalized form, or an empty string if it is invalid.

    Args:
    - emailAddress (str): Email address as entered, for example ' Kayla.Jones@CONTOSO.com '.

    Returns: str: Normalized email address, for example 'Kayla.Jones@contoso.com', or '' if the value is not a valid email address.
    '''
    if not emailAddress or not emailAddress.strip():
        return ""

    try:
        # Skip DNS lookups so each row is validated quickly and without network calls.
        result = validate_email(emailAddress.strip(), check_deliverability=False)
    except EmailNotValidError:
        return ""

    return result.normalized

from email_validator import validate_email, EmailNotValidError
# Add the 'email-validator' library in Library management. Then, in your warehouse, run:
#   CREATE OR ALTER FUNCTION dbo.standardize_email AS EXTERNAL FUNCTION <YourFunctionSetName>.standardize_email;
#   SELECT NULLIF(dbo.standardize_email(Email), '') AS Email FROM dbo.Customer;

@udf.function(max_batch_size=900)
def standardize_email(emailAddress: str) -> str:
    '''
    Description: Validate an email address and return its normalized form. Batch mode lets the warehouse send up to 900 rows per request.

    Args:
    - emailAddress (str): Email address as entered, for example ' Kayla.Jones@CONTOSO.com '.

    Returns: str: Normalized email address, for example 'Kayla.Jones@contoso.com', or '' if it's missing or invalid.
    '''
    if not emailAddress or not emailAddress.strip():
        return ""
    try:
        return validate_email(emailAddress.strip(), check_deliverability=False).normalized
    except EmailNotValidError:
        return ""

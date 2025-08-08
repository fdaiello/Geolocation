import boto3
import os
import json
import logging
import urllib.request
import time

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Fetch environment variables
queue_url = os.getenv('ENV_SQS_QUEUE_URL')
domain = os.getenv('ENV_DOMAIN')
firehose_stream_name = os.getenv('ENV_FIREHOSE_STREAM_NAME')
place_index = os.getenv('ENV_AWS_LOCATION_PLACE_INDEX')

# Validate environment variables
if not queue_url:
    raise ValueError("ENV_SQS_QUEUE_URL is not set")
if not domain:
    raise ValueError("ENV_DOMAIN is not set")
if not firehose_stream_name:
    raise ValueError("ENV_FIREHOSE_STREAM_NAME is not set")
if not place_index:
    raise ValueError("ENV_AWS_LOCATION_PLACE_INDEX is not set")

# SQS client
sqs = boto3.client('sqs')

# Kinesis Firehose client
firehose = boto3.client('firehose')

def lambda_handler(event, context):
    """
    Lambda function to validate addresses using the Geolocation API and send results to Kinesis Firehose.
    """
    location = boto3.client('location')

    logger.info(json.dumps(event))

    try:
        processed_count = 0
        for record in event['Records']:
            # Parse the address fields
            # Parse the SQS message body as JSON
            body = record.get('body')
            if body:
                try:
                    body_json = json.loads(body)
                except Exception as parse_body_error:
                    logger.error(f"Failed to parse SQS body: {parse_body_error}")
                    continue
            else:
                logger.error("No body in SQS record")
                continue

            address = body_json.get('address')
            city = body_json.get('city')
            state = body_json.get('state')
            zip_code = body_json.get('zip')

            # Build the full address string, skipping empty fields and commas
            address_parts = [address or '', city or '', state or '', zip_code or '']
            address_string = ', '.join([part for part in address_parts if part.strip()])
            logger.info(f"Processing address: {address_string}")

            # Call AWS Location Service to validate the address
            location_response = location.search_place_index_for_text(
                IndexName=place_index,
                Text=address_string,
                MaxResults=1
            )

            # Extract latitude and longitude from Location Service response
            latitude = None
            longitude = None
            try:
                place = location_response.get('Results', [{}])[0].get('Place', {})
                logger.info(f"Place details: {place}")
                point = place.get('Geometry', {}).get('Point', [])
                if len(point) == 2:
                    latitude = point[1]
                    longitude = point[0]
            except Exception as parse_error:
                logger.warning(f"Could not extract lat/lon: {parse_error}")

            # Prepare the result object with only latitude and longitude
            result = {
                "address_to_check_id": body_json.get("address_to_check_id"),
                "schema_name": body_json.get("schema_name"),
                "contact_id": body_json.get("contact_id"),
                "dealer_id": body_json.get("dealer_id"),
                "latitude": latitude,
                "longitude": longitude
            }

            # Send the result to Kinesis Firehose
            send_to_firehose(result)
            processed_count += 1

        logger.info(f"Total number of processed records: {processed_count}")
    except Exception as e:
        logger.error(f"Error processing address: {e}", exc_info=True)
        raise

def send_to_firehose(record, retries=3, delay=2):
    for attempt in range(retries):
        try:
            firehose.put_record(
                DeliveryStreamName=firehose_stream_name,
                Record={'Data': json.dumps(record) + '\n'}
            )
            return
        except Exception as e:
            logger.error(f"Failed to send record to Firehose: {e}")
            if attempt < retries - 1:
                time.sleep(delay)
            else:
                raise


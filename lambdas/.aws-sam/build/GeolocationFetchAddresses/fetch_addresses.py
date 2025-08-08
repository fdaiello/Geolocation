import boto3
import os
import logging
import uuid
import time
import json

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# SQS client
sqs = boto3.client('sqs')

# Retrieve and validate environment variables function
def get_env_variable(var_name, cast_func=None):
    """
    Retrieves an environment variable, validates it, and optionally casts it to a specific type.
    """
    value = os.getenv(var_name)
    if value is None:
        raise ValueError(f"{var_name} is not set")
    if cast_func:
        try:
            return cast_func(value)
        except ValueError:
            raise ValueError(f"{var_name} must be of type {cast_func.__name__}")
    return value

# Retrieve and validate environment variables
queue_url = get_env_variable('ENV_SQS_QUEUE_URL')
redshift_workgroup_name = get_env_variable('ENV_REDSHIFT_WORKGROUP_NAME')
redshift_db = get_env_variable('ENV_REDSHIFT_DB')
redshift_region = get_env_variable('ENV_AWS_REGION')

# Retrieve and validate integer environment variables
default_batch_size = get_env_variable('ENV_BATCH_SIZE', cast_func=int)
default_max_queue_size_env = get_env_variable('ENV_MAX_QUEUE_SIZE', cast_func=int)

# Redshift Data API client
redshift_data_client = boto3.client('redshift-data', region_name=redshift_region)

def lambda_handler(event, context):
    """
    AWS Lambda handler that fetches addresses from Redshift,
    Sends them to SQS in batches, and returns a success or failure response.
    """    

    try:
        batch_size, max_queue_size = get_batch_and_queue_size(event)
        queue_check_result = check_sqs_queue_space(queue_url, max_queue_size)
        if queue_check_result is not None:
            return queue_check_result

        generated_batch_id = str(uuid.uuid4())
        fetch_query_id = fetch_addresses_from_redshift(batch_size, generated_batch_id)
        logger.info(fetch_query_id)
        result_response = get_addresses_by_batch_id(generated_batch_id)

        if not result_response.get('Records'):
            logger.warning("No records found in the result response.")
            return {
                'statusCode': 200,
                'body': json.dumps({
                    'message': 'No addresses to process in Geolocation.addresses_to_check',
                    'batch_id': generated_batch_id
                })
            }

        send_result = send_addresses_to_sqs(result_response['Records'], generated_batch_id)
        # Log number of messages successfully sent to queue
        num_records = len(result_response['Records'])
        logger.info(f"Successfully sent {num_records} addresses to SQS queue.")
        return send_result

    except Exception as e:
        logger.error(f"Error: {e}", exc_info=True)
        return {
            'statusCode': 500,
            'body': json.dumps ({
                'message': f'Error: {e}'
            })
        }

# helper functions
def get_batch_and_queue_size(event):
    batch_size = event.get('batch_size', default_batch_size)
    max_queue_size = event.get('max_queue_size', default_max_queue_size_env)
    return batch_size, max_queue_size

def check_sqs_queue_space(queue_url, max_queue_size):
    try:
        queue_attributes = sqs.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=['ApproximateNumberOfMessages']
        )
        current_queue_size = int(queue_attributes.get('Attributes', {}).get('ApproximateNumberOfMessages', 0))
        if current_queue_size >= max_queue_size:
            logger.warning(f"SQS queue {queue_url} is full. Current size: {current_queue_size}, Max size: {max_queue_size}")
            return {
                'statusCode': 429,
                'body': json.dumps({
                    'message': f"SQS queue {queue_url} is full. Cannot process more addresses at the moment.",
                    'current_queue_size': current_queue_size,
                    'max_queue_size': max_queue_size
                })
            }
    except Exception as sqs_check_error:
        logger.error(f"Failed to check SQS queue size: {sqs_check_error}", exc_info=True)
        return {
            'statusCode': 500,
            'body': json.dumps({
                'message': f"Error checking SQS queue size: {sqs_check_error}"
            })
        }
    return None

def fetch_addresses_from_redshift(batch_size, batch_id):
    sql_fetch_addresses = f"CALL Geolocation.sp_fetch_addresses_to_check({batch_size}, '{batch_id}')"
    return execute_and_wait_for_query(sql_fetch_addresses)

def get_addresses_by_batch_id(batch_id):
    sql_select = f"SELECT * FROM Geolocation.addresses_to_check WHERE batch_id = '{batch_id}'"
    select_query_id = execute_and_wait_for_query(sql_select)
    result = redshift_data_client.get_statement_result(Id=select_query_id)
    # Map Redshift result rows to dicts with correct field names
    records = []
    column_names = [col['name'] for col in result.get('ColumnMetadata', [])]
    for row in result.get('Records', []):
        record = {}
        for idx, col in enumerate(column_names):
            value_dict = row[idx]
            if not value_dict:
                value = ""
            else:
                # Redshift Data API returns NULL as {"isNull": True}
                if "isNull" in value_dict and value_dict["isNull"]:
                    value = ""
                else:
                    value = next(iter(value_dict.values()))
            record[col] = value
        records.append(record)
    return {'Records': records}

def send_addresses_to_sqs(records, batch_id):
    success_count = 0
    failed_count = 0
    batch_size = 10
    batches = [records[i:i+batch_size] for i in range(0, len(records), batch_size)]

    for batch in batches:
        entries = []
        for idx, record in enumerate(batch):
            entry = {
                'Id': str(idx),
                'MessageBody': json.dumps(record),
                'MessageAttributes': {
                    'BatchID': {
                        'StringValue': batch_id,
                        'DataType': 'String'
                    }
                }
            }
            entries.append(entry)

        try:
            response = sqs.send_message_batch(
                QueueUrl=queue_url,
                Entries=entries
            )
            success_count += len(response.get('Successful', []))
            failed_count += len(response.get('Failed', []))
            if response.get('Failed'):
                logger.error(f"Failed to send some messages in batch: {response['Failed']}")
                # Optionally rollback failed records
                sql_rollback = f"UPDATE Geolocation.addresses_to_check SET batch_id = NULL WHERE batch_id  = '{batch_id}'"
                rollback_query_id = execute_and_wait_for_query(sql_rollback)
                logger.error(f"Rollback for failed batch: {rollback_query_id}")
        except Exception as sqs_error:
            sql_rollback = f"UPDATE Geolocation.addresses_to_check SET batch_id = NULL WHERE batch_id  = '{batch_id}'"
            rollback_query_id = execute_and_wait_for_query(sql_rollback)
            logger.error(f"ERROR: Failed to send batch to SQS: {sqs_error}. Rollback: {rollback_query_id}", exc_info=True)

    return {
        'statusCode': 200,
        'body': json.dumps({
            'message': f"Successfully sent {success_count} addresses to SQS. Failed: {failed_count}",
            'batch_id': batch_id
        })
    }
       
    
# Helper function to execute SQL and wait for completion
def execute_and_wait_for_query(sql_statement, max_retries=3, base_sleep_time=3):
    """
    Executes a Redshift SQL statement and waits for it to complete with exponential backoff.
    Raises an exception if it fails or times out.
    """
    response = redshift_data_client.execute_statement(
        WorkgroupName=redshift_workgroup_name,
        Database=redshift_db,
        Sql=sql_statement
    )
    query_id = response['Id']
    retries = 0

    while retries < max_retries:
        query_status = redshift_data_client.describe_statement(Id=query_id)
        if query_status['Status'] in ['FINISHED', 'FAILED']:
            break
        sleep_time = base_sleep_time * (2 ** retries)  # Exponential backoff
        logger.info(f"Query {query_id} is in progress. Retrying in {sleep_time} seconds...")
        time.sleep(sleep_time)
        retries += 1

    if retries == max_retries:
        raise TimeoutError("Redshift query polling timed out")
    if query_status['Status'] == 'FAILED':
        raise Exception(f"Redshift query failed: {query_status.get('Error')}")
    
    return query_id



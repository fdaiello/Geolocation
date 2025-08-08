# Geolocation
Geolocation validation pipeline.  
Gets coordinates for addresses using AWS Location Services

## IAC
SAM - Serverless Application Model (on top of Cloud Watch) used to deploy all resources to AWS.

## Resources

### Lambdas
SQS Queue: Addresses to check  

IAM Role: for Lambda  permissions to access Redshift, send message to SQS, send logs to Cloudwatch
IAM Role: for Lambda 2 with permissions to read messages from SQS, send logs to Cloudwatch

Lambda1: Fetch data from the schema geolocation table addresses_to_check in Redshift. 
Send batch of addresses with keys to SQS queue.

Lambda2: Read messages (addresses with keys) from SQS Queue. Validate using AWS Location Services API. Pushes result to Kinesis Firehose.


### Firehose

AWS Data Firehose
Act as a buffer to dump streaming validated data to Redshift.


### Event Bridge

Trigger procedures

## Deploying
    sam validate
    sam build
    sam deploy


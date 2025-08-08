# Lambdas 

## Resources

SQS Queue: AdressestoValidate  

IAM Role: for Lambda  permissions to access Redshift, send message to SQS, send logs to Cloudwatch
IAM Role: for Lambda 2 with permissions to read messages from SQL, send logs to Cloudwatch

Lambda1: Fetch data from Geolocation.contacts_to_check and dealers_to_check tables in Redshift.
Send batch of Adresses to SQS queue.

Lambda2: Read messages (Adresses) from SQS Queue. Validate using AWS Location Services. Pushes result to Data Firehose.


## Usage

This template uses AWS SAM. For lambda function it will build and create artifacts for code, in single command.  
First make sure to install AWS SAM client.  

Use **sam deploy** to deploy the code.  

```
sam validate
sam build
sam deploy
```

## Testing

We can trigger the 1st Lambda function - Fetch Adresses to Queue - with this command

```
aws lambda invoke \
  --function-name GeolocationFetchAddresses \
  --payload '{"batch_size": 1, "max_queue_size": 10}' \
  --cli-binary-format raw-in-base64-out \
  response_fetch.json
```

We can check the content of the validation SQS queue with this command

```
aws sqs receive-message \
  --queue-url https://sqs.us-east-1.amazonaws.com/840245022720/AddressesToCheck\
  --max-number-of-messages 10
```

To count the number of messages in the queue:

```
aws sqs get-queue-attributes \
    --queue-url https://sqs.us-east-1.amazonaws.com/840245022720/AddressesToCheck \
    --attribute-names ApproximateNumberOfMessages
```

If you need to purge the queue, use this command:  

```
aws sqs purge-queue \
  --queue-url https://sqs.us-east-1.amazonaws.com/840245022720/AddressesToCheck
```

We can trigger the 2st Lambda function with this command

```
aws lambda invoke \
  --function-name GeolocationCheckAddress \
  --payload '{}' \
  --cli-binary-format raw-in-base64-out \
  response_validate.json
```

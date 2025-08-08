# KAWS Data Firehose for Geolocation

Deploys a Data Firehose (former Kinesis Firehose) using AWS Cloudformation template.  
Creates underlying S3 bucket to hold data and error logs.  

## Usage

This template uses AWS Cloudformation.  
Use this command to deploy.  

```
aws cloudformation deploy \
  --template-file template.yaml \
  --stack-name Geolocation-firehose \
  --capabilities CAPABILITY_IAM
```

## Testing

We can send data to Firehouse using CLI with the following command:

```
DATA=$(echo -n '{<payload}>' | base64)

aws firehose put-record \
  --delivery-stream-name GeolocationStream \
  --record "{\"Data\": \"$DATA\"}"

```




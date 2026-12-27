// Connections to the AWS services. The SDK reads the keys from the environment
const { S3Client } = require("@aws-sdk/client-s3");
const { GlueClient } = require("@aws-sdk/client-glue");
const { DynamoDBClient } = require("@aws-sdk/client-dynamodb");
const { DynamoDBDocumentClient } = require("@aws-sdk/lib-dynamodb");
const { REGION } = require("./config");

const s3 = new S3Client({ region: REGION });
const glue = new GlueClient({ region: REGION });
// The document client lets us use normal JavaScript objects with DynamoDB
const ddb = DynamoDBDocumentClient.from(new DynamoDBClient({ region: REGION }));

module.exports = { s3, glue, ddb };

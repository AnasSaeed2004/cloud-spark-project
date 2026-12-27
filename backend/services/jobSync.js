// Copies the job status from Glue to the history in DynamoDB
const { GetJobRunCommand } = require("@aws-sdk/client-glue");
const { UpdateCommand } = require("@aws-sdk/lib-dynamodb");
const { glue, ddb } = require("../aws");
const { TABLE } = require("../config");

// Glue has many states. We show only four to the user
const STATUS_MAP = {
  STARTING: "RUNNING",
  RUNNING: "RUNNING",
  STOPPING: "RUNNING",
  WAITING: "QUEUED",
  SUCCEEDED: "COMPLETED",
  FAILED: "FAILED",
  ERROR: "FAILED",
  TIMEOUT: "FAILED",
  STOPPED: "FAILED",
};

// Get the new state from Glue and update the record. Finished jobs do not change
async function syncJob(item) {
  if (item.status === "COMPLETED" || item.status === "FAILED") return item;
  const r = await glue.send(
    new GetJobRunCommand({
      JobName: item.jobName || "analyze-job", // old records have no jobName
      RunId: item.glueRunId,
    }),
  );
  const jr = r.JobRun;
  item.status = STATUS_MAP[jr.JobRunState] || "RUNNING";
  item.glueState = jr.JobRunState;
  item.executionSeconds = jr.ExecutionTime ?? null;
  item.errorMessage = jr.ErrorMessage || null;
  item.completedAt = jr.CompletedOn ? jr.CompletedOn.toISOString() : null;
  // Save the new state in DynamoDB
  await ddb.send(
    new UpdateCommand({
      TableName: TABLE,
      Key: { jobId: item.jobId },
      UpdateExpression:
        "SET #s=:s, glueState=:g, executionSeconds=:e, errorMessage=:m, completedAt=:c",
      ExpressionAttributeNames: { "#s": "status" },
      ExpressionAttributeValues: {
        ":s": item.status,
        ":g": item.glueState,
        ":e": item.executionSeconds,
        ":m": item.errorMessage,
        ":c": item.completedAt,
      },
    }),
  );
  return item;
}

module.exports = { syncJob };
